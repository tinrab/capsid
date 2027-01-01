use std::time::Duration;

use axum::{
    Json,
    body::Body,
    extract::{Path, Query},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::units::bytes_usize;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    blobs::{self, BlobReply, BlobStep, Transfer},
    objects::{self, Answer},
};
use capsid_host::net::read_body;
use capsid_model::{
    NodeId, Validate as _,
    access::ObjectKind,
    api::route,
    bucket::{
        Bucket, Conditions, CopyRequest, CreateRequest, Inspection, KeyQuery, ListQuery, Listing,
        METADATA_HEADER_PREFIX, Object, PIECE_BYTES, Piece, PutRequest,
    },
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::buckets as control,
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
    state.reply(control::Get { target }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Bucket>> {
    state.reply(control::Remove { target }).await
}

// Asks for the voucher of a write, and for another before that one ends.
async fn begin(state: &ApiState, admit: control::Admit) -> Result<(Vec<NodeId>, Transfer)> {
    let control::Admitted {
        project,
        ranked,
        voucher,
    } = state.call(admit.clone()).await?;
    let holders = state.cluster.blob_holders();
    let state = state.clone();
    let transfer = Transfer::new(holders, project, voucher, move || {
        let (state, admit) = (state.clone(), admit.clone());
        Box::pin(async move { Ok(state.call(admit).await?.voucher) })
    });
    Ok((ranked, transfer))
}

// Adds a piece of a blob to the worker that has the most of it and answers
// how much of it is there; an empty piece only asks.
async fn receive(
    state: ApiState,
    Path(target): Path<String>,
    Query(piece): Query<Piece>,
    body: Body,
) -> Result<Json<u64>> {
    let admit = control::Admit {
        target,
        digest: piece.digest.clone(),
        bytes: piece.bytes,
    };
    let (ranked, mut transfer) = begin(&state, admit).await?;
    capsid_host::with_deadline(PIECE_TIMEOUT, "bucket upload", async move {
        let data = read_body(body, bytes_usize(PIECE_BYTES), "a piece of an object").await?;
        let _permit = state.session(&state.uploads, "bucket upload")?;
        let (taker, _) = transfer.taker(&ranked, &piece.digest, piece.bytes).await?;
        let mut held = piece.offset;
        // A holder takes at most a chunk at a time.
        let mut pieces: Vec<&[u8]> = data.chunks(CHUNK_BYTES).collect();
        if pieces.is_empty() {
            pieces.push(&[]);
        }

        for data in pieces {
            let receive = BlobStep::Receive {
                digest: piece.digest.clone(),
                bytes: piece.bytes,
                offset: held,
                data: data.to_vec(),
            };
            let BlobReply::Held(now) = transfer.step(taker, piece.bytes, receive).await? else {
                return Err(Error::unexpected_reply(blobs::HOLDER));
            };
            held = now;
        }
        Ok(Json(held))
    })
    .await?
}

// Writes an object once a majority of the workers that are to hold its blob
// hold it, one of which took its pieces.
async fn put_object(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PutRequest>,
) -> Result<Json<Object>> {
    let write = &request.write;
    // The blob spreads to its holders before the object is written.
    write.validate()?;
    let admit = control::Admit {
        target: target.clone(),
        digest: write.digest.clone(),
        bytes: write.bytes,
    };
    let (ranked, mut transfer) = begin(&state, admit).await?;
    let holders = transfer.spread(&ranked, &write.digest, write.bytes).await?;
    state
        .reply(control::Put {
            target,
            request,
            holders,
        })
        .await
}

// The object's bytes, or the range the request names, with its description
// in the headers.
async fn get_object(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<KeyQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let control::Located {
        project,
        object,
        holders,
        voucher,
    } = state
        .call(control::Head {
            target: target.clone(),
            key: query.key,
        })
        .await?;
    let conditions = objects::conditions(&headers, query.if_match.as_deref())?;
    let Answer {
        status,
        headers,
        part,
    } = objects::answer(&object, &headers, &conditions, METADATA_HEADER_PREFIX)?;
    let Some(part) = part else {
        return Ok((status, headers).into_response());
    };

    let on = control::ContinueRead {
        target,
        digest: object.digest.clone(),
    };
    let blobs = state.cluster.blob_holders();
    let transfer = Transfer::new(blobs, project, voucher, move || {
        let (state, on) = (state.clone(), on.clone());
        Box::pin(async move { state.call(on).await })
    });
    let body = transfer
        .open(holders, object.digest, part.start, part.end)
        .await?;
    Ok((status, headers, body).into_response())
}

async fn head_object(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<KeyQuery>,
) -> Result<Json<Object>> {
    let control::Located { object, .. } = state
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
) -> Result<Json<Object>> {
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
    state.reply(control::Duplicate { target, request }).await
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
