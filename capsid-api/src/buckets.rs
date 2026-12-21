use std::{sync::Arc, time::Duration};

use axum::{
    Json,
    body::{self, Body, Bytes},
    extract::{Path, Query},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::{len_u64, units::MIB};
use capsid_error::{Error, Result};
use capsid_guest_gateway::blobs::{self, BlobReply, BlobStep, HolderRequest};
use capsid_host::net;
use capsid_model::{
    access::ObjectKind,
    api::route,
    bucket::{
        Bucket, Conditions, CopyRequest, CreateRequest, Inspection, KeyQuery, ListQuery, Listing,
        METADATA_HEADER_PREFIX, Object, PIECE_BYTES, Piece, PutRequest, Range, Read, RemoveRequest,
    },
};
use futures_util::stream;

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::buckets as control,
    conversion::to_usize,
    kinds,
};

const PIECE_TIMEOUT: Duration = Duration::from_secs(120);

async fn create(
    state: ApiState,
    headers: HeaderMap,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Bucket>> {
    let owner = kinds::owner(&state, &headers)?;
    state.reply(control::Create { request, owner }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Bucket>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Inspect { target }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Bucket>> {
    state
        .reply(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
}

// Adds a piece of a blob to the first worker that is to hold it and answers
// how much of it is there; an empty piece only asks.
async fn receive(
    state: ApiState,
    Path(target): Path<String>,
    Query(piece): Query<Piece>,
    body: Body,
) -> Result<Json<u64>> {
    let (bucket, holders) = state
        .call(control::Admit {
            target,
            digest: piece.digest.clone(),
            bytes: piece.bytes,
        })
        .await?;
    let first = holders
        .first()
        .copied()
        .ok_or_else(|| Error::busy("no worker can hold the bytes of objects yet"))?;
    capsid_host::with_deadline(PIECE_TIMEOUT, "bucket upload", async move {
        let data = body::to_bytes(body, to_usize(PIECE_BYTES, "bucket piece limit")?)
            .await
            .map_err(|error| {
                Error::quota_exceeded(format!(
                    "a piece of an object exceeds {} MiB",
                    PIECE_BYTES / MIB
                ))
                .with_source(error)
            })?;
        let _permit = state.session(&state.uploads, "bucket upload")?;
        let holders = state.cluster.blob_holders();
        let mut held = piece.offset;
        // A holder takes at most a chunk at a time.
        let mut pieces: Vec<&[u8]> = data.chunks(CHUNK_BYTES).collect();
        if pieces.is_empty() {
            pieces.push(&[]);
        }

        for data in pieces {
            let request = HolderRequest {
                project: bucket.project,
                most: piece.bytes,
                step: BlobStep::Receive {
                    digest: piece.digest.clone(),
                    bytes: piece.bytes,
                    offset: held,
                    data: data.to_vec(),
                },
            };
            let BlobReply::Held(now) = holders.step(first, request).await? else {
                return Err(blobs::unexpected());
            };
            held = now;
        }
        Ok(Json(held))
    })
    .await?
}

// Writes an object once a majority of the workers that are to hold its blob
// hold it, the first of which took its pieces.
async fn put_object(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PutRequest>,
) -> Result<Json<Object>> {
    let PutRequest { request_id, write } = request;
    write.validate()?;
    let (bucket, chosen) = state
        .call(control::Admit {
            target: target.clone(),
            digest: write.digest.clone(),
            bytes: write.bytes,
        })
        .await?;
    let holders = blobs::spread(
        state.cluster.blob_holders().as_ref(),
        bucket.project,
        &chosen,
        &write.digest,
        write.bytes,
    )
    .await?;
    state
        .reply(control::Put {
            target,
            request_id,
            write,
            holders,
        })
        .await
}

fn conditions(headers: &HeaderMap, if_match: Option<&str>) -> Result<Conditions> {
    let text = |name| net::header::<String>(headers, name, "condition");
    let if_match = match if_match {
        Some(value) => Some(value.to_owned()),
        None => text(header::IF_MATCH)?,
    };
    Ok(Conditions::parse(
        if_match.as_deref(),
        text(header::IF_NONE_MATCH)?.as_deref(),
    )?)
}

fn header_value(text: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(text)
        .map_err(|error| Error::invalid("a header value is not valid").with_source(error))
}

fn described(object: &Object) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, header_value(&object.content_type)?);
    headers.insert(header::ETAG, header_value(&object.etag())?);
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    for (name, text) in &object.metadata {
        let name = HeaderName::try_from(format!("{METADATA_HEADER_PREFIX}{name}"))
            .map_err(|error| Error::invalid("a metadata name is not valid").with_source(error))?;
        headers.insert(name, header_value(text)?);
    }
    Ok(headers)
}

// The object's bytes, or the range the request names, with its description
// in the headers.
async fn get_object(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<KeyQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let (bucket, object, sources) = state
        .call(control::Head {
            target,
            key: query.key,
        })
        .await?;
    let mut answer = described(&object)?;
    if conditions(&headers, query.if_match.as_deref())?.admit_read(&object)? == Read::NotModified {
        return Ok((StatusCode::NOT_MODIFIED, answer).into_response());
    }

    let range = net::header::<String>(&headers, header::RANGE, "range")?
        .map(|text| Range::parse(&text))
        .transpose()?
        .flatten();
    let (start, length) = match &range {
        Some(range) => range.within(object.bytes)?,
        None => (0, object.bytes),
    };
    answer.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
    let status = if range.is_some() {
        let end = start + length.saturating_sub(1);
        let content_range = format!("bytes {start}-{end}/{}", object.bytes);
        answer.insert(header::CONTENT_RANGE, header_value(&content_range)?);
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };
    let holders = state.cluster.blob_holders();
    let (project, digest, end) = (bucket.project, object.digest.clone(), start + length);
    let pieces = stream::try_unfold(start, move |offset| {
        let (holders, sources, digest) = (Arc::clone(&holders), sources.clone(), digest.clone());
        async move {
            if offset >= end {
                return Ok(None);
            }

            let mut data =
                blobs::read(holders.as_ref(), project, &sources, &digest, offset).await?;
            if data.is_empty() {
                return Err(Error::internal("an object ended before its size"));
            }

            // A length past `usize` is past the piece too.
            if let Ok(wanted) = usize::try_from(end - offset) {
                data.truncate(wanted);
            }

            let next = offset + len_u64(data.len());
            Ok::<_, Error>(Some((Bytes::from(data), next)))
        }
    });
    let body = Body::from_stream(pieces);
    Ok((status, answer, body).into_response())
}

async fn head_object(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<KeyQuery>,
) -> Result<Json<Object>> {
    let (_, object, _) = state
        .call(control::Head {
            target,
            key: query.key,
        })
        .await?;
    Ok(Json(object))
}

async fn delete_object(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<KeyQuery>,
) -> Result<Json<Option<Object>>> {
    let conditions = Conditions::parse(query.if_match.as_deref(), None)?;
    state
        .reply(control::Delete {
            target,
            key: query.key,
            conditions,
        })
        .await
}

async fn copy_object(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<CopyRequest>,
) -> Result<Json<Object>> {
    state
        .reply(control::Duplicate {
            target,
            request_id: request.request_id,
            copy: request.copy,
        })
        .await
}

async fn list_objects(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Listing>> {
    state.reply(control::ListObjects { target, query }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::BUCKETS,
            collection(ObjectKind::Bucket),
            get(list).post(create),
        )
        .route(route::BUCKET, record(ObjectKind::Bucket), get(inspect))
        .route(
            route::BUCKET_REMOVE,
            record(ObjectKind::Bucket),
            post(remove),
        )
        .route(
            route::BUCKET_BLOBS,
            record(ObjectKind::Bucket),
            put(receive),
        )
        .route(
            route::BUCKET_OBJECTS,
            record(ObjectKind::Bucket),
            get(get_object).put(put_object).delete(delete_object),
        )
        .route(
            route::BUCKET_HEAD,
            record(ObjectKind::Bucket),
            get(head_object),
        )
        .route(
            route::BUCKET_COPY,
            record(ObjectKind::Bucket),
            post(copy_object),
        )
        .route(
            route::BUCKET_LIST,
            record(ObjectKind::Bucket),
            get(list_objects),
        )
}
