use std::{collections::BTreeMap, mem, sync::Arc};

use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::{
    Category, len_u64,
    units::{KIB, MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_model::{
    Name, NodeId, RequestId, UploadId,
    bucket::{
        self, Bucket, Conditions, CopyRequest, DEFAULT_CONTENT_TYPE, DeleteRequest, Deletion,
        KeyQuery, ListQuery, Listing, METADATA_HEADER_PREFIX, NO_HOLDERS, Object, Write,
    },
};
use capsid_protocol::{ContentDigest, guest::REQUEST_HEADER};
use futures_util::StreamExt;
use serde::Serialize;

use crate::{
    Admitted, BlobAdmission, BucketOperation, GuestOperation, GuestReply, ReadableObject,
    blobs::{self, BlobReply, BlobStep, Transfer},
    gateway::{
        Context, ask,
        grants::Asked,
        request::{Parameters, Reply, json_body, parameters},
    },
    objects::{self, Answer},
};

// A copy names its source and target in JSON.
const MAX_COPY_BYTES: usize = bytes_usize(16 * KIB);

// 1,000 keys of 1 KiB, escaped.
const MAX_DELETE_BYTES: usize = bytes_usize(4 * MIB);

// What an object is, apart from its bytes.
#[derive(Clone)]
pub(crate) struct Description {
    pub(crate) key: String,

    pub(crate) content_type: String,

    pub(crate) metadata: BTreeMap<String, String>,

    pub(crate) conditions: Conditions,
}

pub(crate) fn name(text: &str) -> Result<Name> {
    text.parse()
        .map_err(|error| Error::not_found(format!("no bucket is named {text}")).with_source(error))
}

// The object a write of `key` describes in its headers, its metadata under
// `prefix`.
pub(crate) fn description(key: &str, headers: &HeaderMap, prefix: &str) -> Result<Description> {
    let description = Description {
        key: key.to_owned(),
        content_type: content_type(headers)?,
        metadata: metadata(headers, prefix)?,
        conditions: objects::conditions(headers, None)?,
    };
    bucket::validate_key(&description.key)?;
    bucket::validate_metadata(&description.content_type, &description.metadata)?;
    Ok(description)
}

fn metadata(headers: &HeaderMap, prefix: &str) -> Result<BTreeMap<String, String>> {
    let mut metadata = BTreeMap::new();
    for (name, value) in headers {
        if let Some(name) = name.as_str().strip_prefix(prefix) {
            let value = value
                .to_str()
                .map_err(|error| Error::invalid("metadata is not text").with_source(error))?;
            metadata.insert(name.to_owned(), value.to_owned());
        }
    }
    Ok(metadata)
}

fn content_type(headers: &HeaderMap) -> Result<String> {
    Ok(
        net::header::<String>(headers, header::CONTENT_TYPE, "content type")?
            .unwrap_or_else(|| DEFAULT_CONTENT_TYPE.to_owned()),
    )
}

pub(crate) fn declared(headers: &HeaderMap) -> Result<Option<u64>> {
    Ok(net::header(
        headers,
        header::CONTENT_LENGTH,
        "content length",
    )?)
}

// The authority's answer to an operation on an object of `bucket`, as the
// kind of reply it gives.
pub(crate) async fn operate<T: TryFrom<GuestReply, Error = Error>>(
    context: &Context,
    bucket: &Name,
    operation: BucketOperation,
) -> Result<T> {
    let operation = GuestOperation::Bucket {
        bucket: bucket.clone(),
        operation,
    };
    ask(context, operation).await
}

pub(crate) async fn bound(context: &Context) -> Result<Vec<Bucket>> {
    ask(context, GuestOperation::Buckets).await
}

async fn head(context: &Context, bucket: &Name, key: &str) -> Result<Object> {
    let operation = BucketOperation::Head {
        key: key.to_owned(),
    };
    operate(context, bucket, operation).await
}

pub(crate) async fn admit(
    context: &Context,
    bucket: &Name,
    admission: BlobAdmission,
) -> Result<Admitted> {
    operate(context, bucket, BucketOperation::Admit(admission)).await
}

// Asks the leader to admit a transfer, and again before its voucher ends.
pub(crate) async fn begin(
    context: &Arc<Context>,
    bucket: &Name,
    admission: BlobAdmission,
) -> Result<(Admitted, Transfer)> {
    let admitted = admit(context, bucket, admission.clone()).await?;
    let transfer = transfer(context, bucket, admission, &admitted);
    Ok((admitted, transfer))
}

fn transfer(
    context: &Arc<Context>,
    bucket: &Name,
    admission: BlobAdmission,
    admitted: &Admitted,
) -> Transfer {
    let holders = Arc::clone(&context.gateway.holders);
    let (context, bucket) = (Arc::clone(context), bucket.clone());
    Transfer::new(
        holders,
        admitted.project,
        admitted.voucher.clone(),
        move || {
            let (context, bucket) = (Arc::clone(&context), bucket.clone());
            let admission = admission.clone();
            Box::pin(async move { Ok(admit(&context, &bucket, admission).await?.voucher) })
        },
    )
}

pub(crate) fn first(holders: &[NodeId]) -> Result<NodeId> {
    holders
        .first()
        .copied()
        .ok_or_else(|| Error::busy(NO_HOLDERS))
}

// A blob that an upload left on the first of its holders.
pub(crate) struct Uploaded {
    pub(crate) holders: Vec<NodeId>,

    pub(crate) digest: ContentDigest,

    pub(crate) bytes: u64,
}

// Sends a body of `declared` bytes in pieces under a new upload to the first of
// `holders`, or of those the leader picks, where it becomes a blob named by its
// digest.
pub(crate) async fn upload(
    context: &Arc<Context>,
    bucket: &Name,
    body: Body,
    declared: Option<u64>,
    holders: Option<Vec<NodeId>>,
) -> Result<Uploaded> {
    let upload = UploadId::new();
    let admission = BlobAdmission::Upload {
        upload,
        bytes: declared,
    };
    let (admitted, mut transfer) = begin(context, bucket, admission).await?;
    let (most, holders) = (admitted.most, holders.unwrap_or(admitted.holders));
    let holder = first(&holders)?;
    let sent = send(&mut transfer, holder, most, upload, body).await;
    let (digest, bytes) = match sent {
        Ok(blob) => blob,
        Err(error) => {
            let _ = transfer
                .step(holder, most, BlobStep::Discard { upload })
                .await;
            return Err(error);
        }
    };
    Ok(Uploaded {
        holders,
        digest,
        bytes,
    })
}

async fn send(
    transfer: &mut Transfer,
    holder: NodeId,
    most: u64,
    upload: UploadId,
    body: Body,
) -> Result<(ContentDigest, u64)> {
    let mut stream = body.into_data_stream();
    let mut buffer = Vec::with_capacity(CHUNK_BYTES);
    let mut offset = 0;
    let mut started = false;
    loop {
        let next = stream
            .next()
            .await
            .transpose()
            .map_err(|error| Error::invalid("the request body failed").with_source(error))?;
        let ended = next.is_none();
        if let Some(chunk) = next {
            buffer.extend_from_slice(&chunk);
        }

        // The first piece starts the upload, so an empty body sends one too.
        while buffer.len() >= CHUNK_BYTES || (ended && (!buffer.is_empty() || !started)) {
            let rest = buffer.split_off(buffer.len().min(CHUNK_BYTES));
            let data = mem::replace(&mut buffer, rest);
            let length = len_u64(data.len());
            let append = BlobStep::Append {
                upload,
                offset,
                data,
            };
            let BlobReply::Held(held) = transfer.step(holder, most, append).await? else {
                return Err(Error::unexpected_reply(blobs::HOLDER));
            };
            offset += length;
            started = true;
            if held != offset {
                return Err(Error::conflict(
                    "the object's worker lost part of the upload; send it again",
                ));
            }
        }

        if ended {
            break;
        }
    }

    let finish = BlobStep::Finish { upload };
    match transfer.step(holder, most, finish).await? {
        BlobReply::Blob { digest, bytes } => Ok((digest, bytes)),
        _ => Err(Error::unexpected_reply(blobs::HOLDER)),
    }
}

// Records an object whose blob is on the first of its holders, once a
// majority of them holds it.
pub(crate) async fn commit(
    context: &Arc<Context>,
    bucket: &Name,
    description: Description,
    uploaded: Uploaded,
    request: Option<RequestId>,
) -> Result<Object> {
    let Uploaded {
        holders,
        digest,
        bytes,
    } = uploaded;
    let admission = BlobAdmission::Write {
        digest: digest.clone(),
        bytes,
        holders: holders.clone(),
    };
    let (_, mut transfer) = begin(context, bucket, admission).await?;
    let holders = transfer.spread(&holders, &digest, bytes).await?;
    let write = Write {
        key: description.key,
        digest,
        bytes,
        content_type: description.content_type,
        metadata: description.metadata,
        conditions: description.conditions,
    };
    let operation = BucketOperation::Put {
        request,
        write,
        holders,
    };
    operate(context, bucket, operation).await
}

pub(crate) async fn write(
    context: &Arc<Context>,
    bucket: &Name,
    description: Description,
    body: Body,
    declared: Option<u64>,
    request: Option<RequestId>,
) -> Result<Object> {
    // A body that a condition refuses is not sent, unless the object is this
    // request's own from an earlier try.
    if !description.conditions.is_empty() {
        let current = match head(context, bucket, &description.key).await {
            Ok(object) => Some(object),
            Err(error) if error.is_not_found() => None,
            Err(error) => return Err(error),
        };
        if let Err(error) = description.conditions.admit_write(current.as_ref())
            && !current.is_some_and(|object| request.is_some() && object.request_id == request)
        {
            return Err(error.into());
        }
    }

    let uploaded = upload(context, bucket, body, declared, None).await?;
    commit(context, bucket, description, uploaded, request).await
}

// An object's bytes, or the range the request names, with the headers that
// describe it.
pub(crate) async fn read(
    context: &Arc<Context>,
    bucket: Name,
    key: &str,
    headers: &HeaderMap,
    prefix: &str,
) -> Result<Response> {
    let conditions = objects::conditions(headers, None)?;
    let grants = &context.gateway.grants;
    let asked = Asked {
        attempt: context.attempt.instance.attempt,
        script: context.script.get().cloned(),
        bucket,
        key: key.to_owned(),
    };
    let send = async |readable: ReadableObject| {
        let ReadableObject { object, admitted } = readable;
        let Answer {
            status,
            headers,
            part,
        } = objects::answer(&object, headers, &conditions, prefix)?;
        let Some(part) = part else {
            return Ok((status, headers).into_response());
        };

        let admission = BlobAdmission::Read {
            digest: object.digest.clone(),
        };
        let body = transfer(context, &asked.bucket, admission, &admitted)
            .open(admitted.holders, object.digest, part.start, part.end)
            .await?;
        Ok((status, headers, body).into_response())
    };
    if let Some(known) = grants.get(&asked, &conditions) {
        if let Ok(response) = send(known).await {
            return Ok(response);
        }

        // Other workers may hold the bytes by now, or none.
        grants.forget(&asked);
    }

    let operation = BucketOperation::Read {
        key: key.to_owned(),
    };
    let readable: ReadableObject = operate(context, &asked.bucket, operation).await?;
    grants.keep(asked.clone(), readable.clone());
    send(readable).await
}

pub(crate) async fn list_bound(State(context): State<Arc<Context>>) -> Reply<Vec<Bucket>> {
    Ok(Json(bound(&context).await?))
}

pub(crate) async fn get_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let query = parameters(query)?;
    let bucket = name(&bucket)?;
    read(
        &context,
        bucket,
        &query.key,
        &headers,
        METADATA_HEADER_PREFIX,
    )
    .await
}

pub(crate) async fn put_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
    headers: HeaderMap,
    body: Body,
) -> Reply<Object> {
    let query = parameters(query)?;
    let description = description(&query.key, &headers, METADATA_HEADER_PREFIX)?;
    let request = net::header(&headers, REQUEST_HEADER, "request ID")?;
    let declared = declared(&headers)?;
    let bucket = name(&bucket)?;
    let object = write(&context, &bucket, description, body, declared, request).await?;
    Ok(Json(object))
}

// The failure of a removal that found no object, which names the key, so that a
// client can tell it from a bucket that isn't there.
#[derive(Serialize)]
struct Absent {
    failure: Category,

    reason: String,

    key: String,
}

pub(crate) async fn delete_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
    headers: HeaderMap,
) -> Result<Response> {
    let query = parameters(query)?;
    let conditions = objects::conditions(&headers, query.if_match.as_deref())?;
    let operation = BucketOperation::Delete {
        key: query.key.clone(),
        conditions,
    };
    let removed: Option<Object> = operate(&context, &name(&bucket)?, operation).await?;
    Ok(removed.map_or_else(
        || {
            let absent = Absent {
                failure: Category::NotFound,
                reason: format!("object {} not found", query.key),
                key: query.key,
            };
            (StatusCode::NOT_FOUND, Json(absent)).into_response()
        },
        |object| Json(object).into_response(),
    ))
}

pub(crate) async fn delete_objects(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    body: Body,
) -> Reply<Deletion> {
    let request: DeleteRequest = json_body(body, MAX_DELETE_BYTES, "invalid deletion").await?;
    let keys = request.keys.into_iter();
    let operation = BucketOperation::DeleteMany {
        objects: keys.map(|key| (key, Conditions::default())).collect(),
        after: request.after,
    };
    Ok(Json(operate(&context, &name(&bucket)?, operation).await?))
}

pub(crate) async fn head_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
) -> Reply<Object> {
    let query = parameters(query)?;
    Ok(Json(head(&context, &name(&bucket)?, &query.key).await?))
}

pub(crate) async fn copy_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    body: Body,
) -> Reply<Object> {
    let request: CopyRequest = json_body(body, MAX_COPY_BYTES, "invalid copy").await?;
    let operation = BucketOperation::Copy {
        request: request.request_id,
        copy: request.copy,
    };
    Ok(Json(operate(&context, &name(&bucket)?, operation).await?))
}

pub(crate) async fn list_objects(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<ListQuery>,
) -> Reply<Listing> {
    let operation = BucketOperation::List {
        query: parameters(query)?,
    };
    let listing: Listing = operate(&context, &name(&bucket)?, operation).await?;
    Ok(Json(listing))
}
