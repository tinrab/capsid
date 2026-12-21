use std::{collections::BTreeMap, mem, sync::Arc, time::Duration};

use axum::{
    Json,
    body::{Body, Bytes},
    extract::{Path, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_cluster_protocol::CHUNK_BYTES;
use capsid_core::len_u64;
use capsid_error::{Error, Result};
use capsid_host::{net, with_deadline};
use capsid_model::{
    Name, NodeId, ProjectId, RequestId, UploadId,
    bucket::{
        self, Access, Bucket, Conditions, CopyRequest, DEFAULT_CONTENT_TYPE, KeyQuery, ListQuery,
        Listing, METADATA_HEADER_PREFIX, Object, Range, Read, Write,
    },
};
use capsid_protocol::{ContentDigest, guest::REQUEST_HEADER};
use futures_util::{StreamExt, stream};
use tokio::time::{self, Instant};

use crate::{
    BucketOperation, GuestOperation, GuestReply,
    blobs::{self, BlobReply, BlobStep, HolderRequest},
    gateway::{
        AUTHORITY_TIMEOUT, Context, authority,
        routes::{Parameters, json_body, parameters},
    },
    reply::unexpected,
};

// A read waits this long for a holder that answers busy.
const READ_TIMEOUT: Duration = Duration::from_secs(600);

// How long a busy read waits to try again.
const RETRY_INTERVAL: Duration = Duration::from_millis(500);

// A copy names its source and target in JSON.
const MAX_COPY_BYTES: usize = 16 * 1024;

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
        conditions: conditions(headers)?,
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

pub(crate) fn conditions(headers: &HeaderMap) -> Result<Conditions> {
    let text = |name| net::header::<String>(headers, name, "condition");
    Ok(Conditions::parse(
        text(header::IF_MATCH)?.as_deref(),
        text(header::IF_NONE_MATCH)?.as_deref(),
    )?)
}

fn range(headers: &HeaderMap) -> Result<Option<Range>> {
    Ok(net::header::<String>(headers, header::RANGE, "range")?
        .map(|text| Range::parse(&text))
        .transpose()?
        .flatten())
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

pub(crate) fn header_value(text: &str) -> Result<HeaderValue> {
    HeaderValue::from_str(text)
        .map_err(|error| Error::invalid("a header value is not valid").with_source(error))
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
    authority(context, operation).await?.try_into()
}

pub(crate) async fn bound(context: &Context) -> Result<Vec<Bucket>> {
    authority(context, GuestOperation::Buckets)
        .await?
        .try_into()
}

async fn head(context: &Context, bucket: &Name, key: &str) -> Result<Object> {
    let operation = BucketOperation::Head {
        key: key.to_owned(),
    };
    operate(context, bucket, operation).await
}

// What the leader admits of a step on an object's bytes: the project, the
// most one object may hold, and the workers that hold the blob.
#[derive(Clone)]
pub(crate) struct Admitted {
    pub(crate) project: ProjectId,

    pub(crate) most: u64,

    pub(crate) holders: Vec<NodeId>,
}

impl Admitted {
    fn first(&self) -> Result<NodeId> {
        self.holders
            .first()
            .copied()
            .ok_or_else(|| Error::busy("no worker can hold the bytes of objects yet"))
    }
}

pub(crate) async fn admit(
    context: &Context,
    bucket: &Name,
    access: Access,
    digest: Option<ContentDigest>,
    bytes: Option<u64>,
) -> Result<Admitted> {
    let operation = GuestOperation::Bucket {
        bucket: bucket.clone(),
        operation: BucketOperation::Admit {
            access,
            digest,
            bytes,
        },
    };
    let GuestReply::Admitted {
        project,
        most,
        holders,
    } = authority(context, operation).await?
    else {
        return Err(unexpected());
    };
    Ok(Admitted {
        project,
        most,
        holders,
    })
}

// A step on a holder of the admitted blob.
pub(crate) async fn step(
    context: &Context,
    admitted: &Admitted,
    holder: NodeId,
    step: BlobStep,
) -> Result<BlobReply> {
    let request = HolderRequest {
        project: admitted.project,
        most: admitted.most,
        step,
    };
    with_deadline(
        AUTHORITY_TIMEOUT,
        "bucket blob",
        context.gateway.holders.step(holder, request),
    )
    .await?
}

// A blob that an upload left on the first of its holders.
pub(crate) struct Uploaded {
    pub(crate) admitted: Admitted,

    pub(crate) digest: ContentDigest,

    pub(crate) bytes: u64,
}

// Sends a body in pieces under a new upload to the first of the admitted
// holders, where it becomes a blob named by its digest.
pub(crate) async fn upload(context: &Context, admitted: Admitted, body: Body) -> Result<Uploaded> {
    let upload = UploadId::new();
    let sent = send(context, &admitted, upload, body).await;
    let (digest, bytes) = match sent {
        Ok(blob) => blob,
        Err(error) => {
            if let Ok(first) = admitted.first() {
                let _ = step(context, &admitted, first, BlobStep::Discard { upload }).await;
            }
            return Err(error);
        }
    };
    Ok(Uploaded {
        admitted,
        digest,
        bytes,
    })
}

async fn send(
    context: &Context,
    admitted: &Admitted,
    upload: UploadId,
    body: Body,
) -> Result<(ContentDigest, u64)> {
    let first = admitted.first()?;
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
            let BlobReply::Held(held) = step(context, admitted, first, append).await? else {
                return Err(unexpected());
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

    match step(context, admitted, first, BlobStep::Finish { upload }).await? {
        BlobReply::Blob { digest, bytes } => Ok((digest, bytes)),
        _ => Err(unexpected()),
    }
}

// Records an object whose blob is on the first of its holders, once a
// majority of them holds it.
pub(crate) async fn commit(
    context: &Context,
    bucket: &Name,
    description: Description,
    uploaded: Uploaded,
    request: Option<RequestId>,
) -> Result<Object> {
    let Uploaded {
        admitted,
        digest,
        bytes,
    } = uploaded;
    let holders = blobs::spread(
        context.gateway.holders.as_ref(),
        admitted.project,
        &admitted.holders,
        &digest,
        bytes,
    )
    .await?;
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
    context: &Context,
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
            && !current.is_some_and(|object| request.is_some() && object.request == request)
        {
            return Err(error.into());
        }
    }

    let admitted = admit(context, bucket, Access::Write, None, declared).await?;
    let uploaded = upload(context, admitted, body).await?;
    commit(context, bucket, description, uploaded, request).await
}

async fn piece(
    context: &Context,
    admitted: &Admitted,
    digest: &ContentDigest,
    offset: u64,
) -> Result<Vec<u8>> {
    let deadline = Instant::now() + READ_TIMEOUT;
    loop {
        let holders = context.gateway.holders.as_ref();
        match blobs::read(holders, admitted.project, &admitted.holders, digest, offset).await {
            Ok(data) => return Ok(data),
            Err(error) if error.is_busy() && Instant::now() < deadline => {
                time::sleep(RETRY_INTERVAL).await;
            }
            Err(error) => return Err(error),
        }
    }
}

// The bytes of an object from `start`, `length` of them, read from its
// holders as the body is sent.
fn stream(
    context: Arc<Context>,
    admitted: Admitted,
    object: &Object,
    start: u64,
    length: u64,
) -> Body {
    let (digest, end) = (object.digest.clone(), start + length);
    let pieces = stream::try_unfold(start, move |offset| {
        let (context, admitted, digest) = (Arc::clone(&context), admitted.clone(), digest.clone());
        async move {
            if offset >= end {
                return Ok(None);
            }

            let mut data = piece(&context, &admitted, &digest, offset).await?;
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
    Body::from_stream(pieces)
}

// The headers that describe an object, its metadata under `prefix`.
fn described(object: &Object, prefix: &str) -> Result<HeaderMap> {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, header_value(&object.content_type)?);
    headers.insert(header::ETAG, header_value(&object.etag())?);
    headers.insert(
        header::LAST_MODIFIED,
        header_value(&object.written_at.http_date())?,
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    for (name, text) in &object.metadata {
        let name = HeaderName::try_from(format!("{prefix}{name}"))
            .map_err(|error| Error::invalid("a metadata name is not valid").with_source(error))?;
        headers.insert(name, header_value(text)?);
    }
    Ok(headers)
}

// An object's bytes, or the range the request names, with the headers that
// describe it.
pub(crate) async fn read(
    context: Arc<Context>,
    bucket: Name,
    key: &str,
    headers: &HeaderMap,
    prefix: &str,
) -> Result<Response> {
    let object = head(&context, &bucket, key).await?;
    let mut answer = described(&object, prefix)?;
    if conditions(headers)?.admit_read(&object)? == Read::NotModified {
        return Ok((StatusCode::NOT_MODIFIED, answer).into_response());
    }

    let range = range(headers)?;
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
    let admitted = admit(
        &context,
        &bucket,
        Access::Read,
        Some(object.digest.clone()),
        None,
    )
    .await?;
    let body = stream(context, admitted, &object, start, length);
    Ok((status, answer, body).into_response())
}

pub(crate) async fn list_bound(State(context): State<Arc<Context>>) -> Result<Json<Vec<Bucket>>> {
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
        context,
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
) -> Result<Json<Object>> {
    let query = parameters(query)?;
    let description = description(&query.key, &headers, METADATA_HEADER_PREFIX)?;
    let request = net::header(&headers, REQUEST_HEADER, "request ID")?;
    let declared = declared(&headers)?;
    let bucket = name(&bucket)?;
    let object = write(&context, &bucket, description, body, declared, request).await?;
    Ok(Json(object))
}

pub(crate) async fn delete_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
    headers: HeaderMap,
) -> Result<Json<Option<Object>>> {
    let query = parameters(query)?;
    let mut conditions = conditions(&headers)?;
    if let Some(expected) = &query.if_match {
        conditions.if_match = Some(bucket::parse_etag(expected)?);
    }

    let operation = BucketOperation::Delete {
        key: query.key,
        conditions,
    };
    Ok(Json(operate(&context, &name(&bucket)?, operation).await?))
}

pub(crate) async fn head_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    query: Parameters<KeyQuery>,
) -> Result<Json<Object>> {
    let query = parameters(query)?;
    Ok(Json(head(&context, &name(&bucket)?, &query.key).await?))
}

pub(crate) async fn copy_object(
    State(context): State<Arc<Context>>,
    Path(bucket): Path<String>,
    body: Body,
) -> Result<Json<Object>> {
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
) -> Result<Json<Listing>> {
    let operation = BucketOperation::List {
        query: parameters(query)?,
    };
    let listing: Listing = operate(&context, &name(&bucket)?, operation).await?;
    Ok(Json(listing))
}
