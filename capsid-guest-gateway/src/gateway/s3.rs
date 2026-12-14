use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write as _,
    sync::{Arc, Mutex},
};

use axum::{
    body::{self, Body},
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_core::{Category, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, Name, UploadId,
    bucket::{self, CopyObject, ListQuery, Listing, MAX_LIST, MAX_PARTS, Object, etag, parse_etag},
};
use capsid_protocol::{ContentDigest, guest::PATH_PREFIX};
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

use crate::{
    BucketOperation,
    blobs::{BlobReply, BlobStep},
    gateway::{
        Context, UNKNOWN_ENDPOINT,
        buckets::{self, Description},
    },
    reply::unexpected,
};

const NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

const METADATA_PREFIX: &str = "x-amz-meta-";

const COPY_SOURCE: &str = "x-amz-copy-source";

const METADATA_DIRECTIVE: &str = "x-amz-metadata-directive";

const CONTENT_SHA256: &str = "x-amz-content-sha256";

// A `DeleteObjects` body names at most 1,000 keys of up to 1 KiB, escaped.
const MAX_DELETE_BYTES: usize = 8 * 1024 * 1024;

// A `CompleteMultipartUpload` body lists up to 10,000 parts.
const MAX_COMPLETE_BYTES: usize = 2 * 1024 * 1024;

const MAX_DELETE_KEYS: usize = 1_000;

// Uploads in progress across the guests of this worker.
const MAX_MULTIPARTS: usize = 1_024;

const XML: &str = "application/xml";

struct Multipart {
    attempt: AttemptId,

    bucket: Name,

    key: String,

    content_type: String,

    metadata: BTreeMap<String, String>,

    parts: BTreeMap<u32, (ContentDigest, u64)>,
}

#[derive(Default)]
pub(crate) struct Multiparts(Mutex<HashMap<UploadId, Multipart>>);

// What a request names: a bucket and a key, decoded, and the query.
#[derive(Default)]
struct Target {
    bucket: Option<String>,

    key: Option<String>,

    query: BTreeMap<String, String>,
}

impl Target {
    fn parse(path: &str, query: Option<&str>) -> Result<Self> {
        let path = path.strip_prefix('/').unwrap_or(path);
        let (bucket, key) = match path.split_once('/') {
            Some((bucket, key)) => (bucket, Some(key).filter(|key| !key.is_empty())),
            None => (path, None),
        };
        let mut pairs = BTreeMap::new();
        for pair in query
            .unwrap_or_default()
            .split('&')
            .filter(|pair| !pair.is_empty())
        {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            pairs.insert(decode(name)?, decode(value)?);
        }
        Ok(Self {
            bucket: Some(bucket)
                .filter(|bucket| !bucket.is_empty())
                .map(decode)
                .transpose()?,
            key: key.map(decode).transpose()?,
            query: pairs,
        })
    }

    fn has(&self, name: &str) -> bool {
        self.query.contains_key(name)
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.query.get(name).map(String::as_str)
    }
}

fn decode(text: &str) -> Result<String> {
    Ok(percent_decode_str(text)
        .decode_utf8()
        .map_err(|error| Error::invalid("a path is not UTF-8").with_source(error))?
        .into_owned())
}

fn encode(text: &str) -> String {
    utf8_percent_encode(text, NON_ALPHANUMERIC).to_string()
}

fn escape(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            '"' => escaped.push_str("&quot;"),
            '\'' => escaped.push_str("&apos;"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn unescape(text: &str) -> Result<String> {
    let mut plain = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        plain.push_str(&rest[..start]);
        let end = rest[start..]
            .find(';')
            .ok_or_else(|| Error::invalid("an XML entity has no end"))?;
        let entity = &rest[start + 1..start + end];
        let character = match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let code = match entity.strip_prefix("#x") {
                    Some(hex) => u32::from_str_radix(hex, 16).ok(),
                    None => entity
                        .strip_prefix('#')
                        .and_then(|decimal| decimal.parse().ok()),
                };
                code.and_then(char::from_u32)
                    .ok_or_else(|| Error::invalid("an XML entity is not known"))?
            }
        };
        plain.push(character);
        rest = &rest[start + end + 1..];
    }

    plain.push_str(rest);
    Ok(plain)
}

// The contents of each `<tag>` element in `xml`, in order; S3's request
// bodies don't nest an element in one of its own name.
fn elements<'a>(xml: &'a str, tag: &str) -> Vec<&'a str> {
    let (open, close) = (format!("<{tag}>"), format!("</{tag}>"));
    let mut found = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let inner = &rest[start + open.len()..];
        let Some(end) = inner.find(&close) else {
            break;
        };
        found.push(&inner[..end]);
        rest = &inner[end + close.len()..];
    }
    found
}

fn element(xml: &str, tag: &str) -> Option<String> {
    elements(xml, tag).first().map(|text| (*text).to_owned())
}

fn document(root: &str, body: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<{root} xmlns=\"{NAMESPACE}\">{body}</{root}>"
    )
}

fn xml(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, XML)], body).into_response()
}

// S3's code and status for an error; a missing record is a key or a bucket
// as the request names one.
fn code(error: &Error, object: bool) -> (StatusCode, &'static str) {
    match error.category() {
        Category::NotFound if object => (StatusCode::NOT_FOUND, "NoSuchKey"),
        Category::NotFound => (StatusCode::NOT_FOUND, "NoSuchBucket"),
        Category::PreconditionFailed => (StatusCode::PRECONDITION_FAILED, "PreconditionFailed"),
        Category::PermissionDenied | Category::Unauthenticated => {
            (StatusCode::FORBIDDEN, "AccessDenied")
        }
        Category::InvalidInput => (StatusCode::BAD_REQUEST, "InvalidRequest"),
        Category::QuotaExceeded | Category::StorageFull => (StatusCode::FORBIDDEN, "QuotaExceeded"),
        Category::Conflict => (StatusCode::CONFLICT, "OperationAborted"),
        Category::Busy | Category::TimedOut => (StatusCode::SERVICE_UNAVAILABLE, "SlowDown"),
        Category::Unsupported => (StatusCode::NOT_IMPLEMENTED, "NotImplemented"),
        Category::Internal => (StatusCode::INTERNAL_SERVER_ERROR, "InternalError"),
    }
}

fn failure(error: &Error, target: &Target) -> Response {
    let (status, code) = code(error, target.key.is_some());
    let mut body = format!(
        "<Code>{code}</Code><Message>{}</Message>",
        escape(&error.to_string())
    );
    if let Some(bucket) = &target.bucket {
        let _ = write!(body, "<BucketName>{}</BucketName>", escape(bucket));
    }

    if let Some(key) = &target.key {
        let _ = write!(body, "<Key>{}</Key>", escape(key));
    }
    xml(
        status,
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error>{body}</Error>"),
    )
}

fn unsupported(what: &str) -> Error {
    Error::unsupported(format!(
        "the S3 form of the guest API does not offer {what}"
    ))
}

pub(crate) async fn serve(State(context): State<Arc<Context>>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    if path == PATH_PREFIX || path.starts_with(&format!("{PATH_PREFIX}/")) {
        return Error::not_found(UNKNOWN_ENDPOINT).into_response();
    }

    let target = match Target::parse(&path, request.uri().query()) {
        Ok(target) => target,
        Err(error) => return failure(&error, &Target::default()),
    };
    match handle(context, &target, request).await {
        Ok(response) => response,
        Err(error) => failure(&error, &target),
    }
}

async fn handle(context: Arc<Context>, target: &Target, request: Request) -> Result<Response> {
    let method = request.method().clone();
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let Some(bucket) = &target.bucket else {
        return match method {
            Method::GET => list_buckets(&context).await,
            _ => Err(unsupported("this request on the service")),
        };
    };
    let bucket = buckets::name(bucket)?;
    let Some(key) = &target.key else {
        return match method {
            Method::HEAD => head_bucket(&context, &bucket).await,
            Method::GET if target.has("location") => {
                Ok(xml(StatusCode::OK, document("LocationConstraint", "")))
            }
            Method::GET if target.has("uploads") => Err(unsupported("ListMultipartUploads")),
            Method::GET => list_objects(&context, &bucket, target).await,
            Method::POST if target.has("delete") => delete_objects(&context, &bucket, body).await,
            _ => Err(unsupported(
                "bucket changes; create buckets with capsid bucket create",
            )),
        };
    };
    if headers
        .get(CONTENT_SHA256)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("STREAMING-"))
    {
        return Err(unsupported("aws-chunked bodies; send it over plain HTTP"));
    }

    let upload = target
        .get("uploadId")
        .map(|id| {
            id.parse::<UploadId>().map_err(|error| {
                Error::not_found(format!("upload {id} is not here")).with_source(error)
            })
        })
        .transpose()?;
    match (method, upload) {
        (Method::GET | Method::HEAD, None) => {
            buckets::read(context, bucket, key, &headers, METADATA_PREFIX).await
        }
        (Method::PUT, Some(_)) if headers.contains_key(COPY_SOURCE) => {
            Err(unsupported("UploadPartCopy"))
        }
        (Method::PUT, Some(upload)) => {
            let number = target
                .get("partNumber")
                .and_then(|number| number.parse::<u32>().ok())
                .filter(|number| (1..=MAX_PARTS).contains(number))
                .ok_or_else(|| Error::invalid(format!("a part number is 1 to {MAX_PARTS}")))?;
            upload_part(&context, &bucket, key, upload, number, &headers, body).await
        }
        (Method::PUT, None) if headers.contains_key(COPY_SOURCE) => {
            copy_object(&context, &bucket, key, &headers).await
        }
        (Method::PUT, None) => put_object(&context, &bucket, key, &headers, body).await,
        (Method::DELETE, Some(upload)) => {
            abort(&context, upload);
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        (Method::DELETE, None) => delete_object(&context, &bucket, key, &headers).await,
        (Method::POST, None) if target.has("uploads") => {
            create_multipart(&context, &bucket, key, &headers)
        }
        (Method::POST, Some(upload)) => {
            complete_multipart(&context, &bucket, key, upload, body).await
        }
        (Method::GET, Some(_)) => Err(unsupported("ListParts")),
        _ => Err(unsupported("this request on an object")),
    }
}

async fn list_buckets(context: &Context) -> Result<Response> {
    let mut list = String::new();
    for bucket in buckets::bound(context).await? {
        let _ = write!(
            list,
            "<Bucket><Name>{}</Name><CreationDate>{}</CreationDate></Bucket>",
            escape(bucket.name.as_str()),
            bucket.created_at.timestamp()
        );
    }

    let owner = "<Owner><ID>capsid</ID><DisplayName>capsid</DisplayName></Owner>";
    Ok(xml(
        StatusCode::OK,
        document(
            "ListAllMyBucketsResult",
            &format!("{owner}<Buckets>{list}</Buckets>"),
        ),
    ))
}

async fn head_bucket(context: &Context, bucket: &Name) -> Result<Response> {
    if buckets::bound(context)
        .await?
        .iter()
        .any(|bound| bound.name == *bucket)
    {
        return Ok(StatusCode::OK.into_response());
    }
    Err(Error::not_found(format!("bucket {bucket} is not bound")))
}

fn token(key: &str) -> String {
    key.bytes().fold(String::new(), |mut hex, byte| {
        let _ = write!(hex, "{byte:02x}");
        hex
    })
}

fn untoken(token: &str) -> Result<String> {
    let invalid = || Error::invalid("the continuation token is not valid");
    let bytes = (0..token.len())
        .step_by(2)
        .map(|at| {
            token
                .get(at..at + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                .ok_or_else(invalid)
        })
        .collect::<Result<Vec<_>>>()?;
    String::from_utf8(bytes).map_err(|error| invalid().with_source(error))
}

async fn list_objects(context: &Context, bucket: &Name, target: &Target) -> Result<Response> {
    let url = target.get("encoding-type") == Some("url");
    let text = |value: &str| if url { encode(value) } else { escape(value) };
    let max_keys = target
        .get("max-keys")
        .map(|keys| {
            keys.parse::<u32>()
                .map_err(|error| Error::invalid("max-keys is a number").with_source(error))
        })
        .transpose()?
        .unwrap_or(MAX_LIST)
        .min(MAX_LIST);
    let continuation = target.get("continuation-token");
    let start_after = target.get("start-after");
    let after = match continuation {
        Some(token) => Some(untoken(token)?),
        None => start_after.map(str::to_owned),
    };
    let query = ListQuery {
        prefix: target.get("prefix").unwrap_or_default().to_owned(),
        delimiter: target
            .get("delimiter")
            .filter(|delimiter| !delimiter.is_empty())
            .map(str::to_owned),
        after,
        limit: Some(max_keys.max(1)),
    };
    let listing: Listing = if max_keys == 0 {
        Listing::default()
    } else {
        buckets::operate(
            context,
            bucket,
            BucketOperation::List {
                query: query.clone(),
            },
        )
        .await?
        .try_into()?
    };

    let mut body = format!(
        "<Name>{}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount><MaxKeys>{max_keys}</MaxKeys><IsTruncated>{}</IsTruncated>",
        escape(bucket.as_str()),
        text(&query.prefix),
        listing.objects.len() + listing.prefixes.len(),
        listing.next.is_some()
    );
    if let Some(delimiter) = &query.delimiter {
        let _ = write!(body, "<Delimiter>{}</Delimiter>", text(delimiter));
    }

    if let Some(token) = continuation {
        let _ = write!(
            body,
            "<ContinuationToken>{}</ContinuationToken>",
            escape(token)
        );
    }

    if let Some(start_after) = start_after {
        let _ = write!(body, "<StartAfter>{}</StartAfter>", text(start_after));
    }

    if let Some(next) = &listing.next {
        let _ = write!(
            body,
            "<NextContinuationToken>{}</NextContinuationToken>",
            token(next)
        );
    }

    if url {
        body.push_str("<EncodingType>url</EncodingType>");
    }

    for object in &listing.objects {
        let _ = write!(
            body,
            "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            text(&object.key),
            object.written_at.timestamp(),
            escape(&object.etag()),
            object.bytes
        );
    }

    for prefix in &listing.prefixes {
        let _ = write!(
            body,
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            text(prefix)
        );
    }
    Ok(xml(StatusCode::OK, document("ListBucketResult", &body)))
}

fn description(key: &str, headers: &HeaderMap) -> Result<Description> {
    let description = Description {
        key: key.to_owned(),
        content_type: buckets::content_type(headers)?,
        metadata: buckets::metadata(headers, METADATA_PREFIX)?,
        conditions: buckets::conditions(headers)?,
    };
    bucket::validate_key(&description.key)?;
    bucket::validate_metadata(&description.content_type, &description.metadata)?;
    Ok(description)
}

fn with_etag(object: &Object) -> Result<Response> {
    let mut response = StatusCode::OK.into_response();
    response
        .headers_mut()
        .insert(header::ETAG, buckets::header_value(&object.etag())?);
    Ok(response)
}

async fn put_object(
    context: &Context,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let description = description(key, headers)?;
    let declared = buckets::declared(headers)?;
    let object = buckets::write(context, bucket, description, body, declared, None).await?;
    with_etag(&object)
}

async fn copy_object(
    context: &Context,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let source = headers
        .get(COPY_SOURCE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let source = source.split_once('?').map_or(source, |(source, _)| source);
    let source = decode(source.strip_prefix('/').unwrap_or(source))?;
    let (source_bucket, source_key) = source
        .split_once('/')
        .ok_or_else(|| Error::invalid("a copy source is BUCKET/KEY"))?;
    let replace = headers
        .get(METADATA_DIRECTIVE)
        .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"REPLACE"));
    let target = description(key, headers)?;
    let copy = CopyObject {
        source_bucket: buckets::name(source_bucket)?,
        source_key: source_key.to_owned(),
        key: target.key,
        content_type: replace.then_some(target.content_type),
        metadata: replace.then_some(target.metadata),
        conditions: target.conditions,
    };
    let object: Object = buckets::operate(
        context,
        bucket,
        BucketOperation::Copy {
            request: None,
            copy,
        },
    )
    .await?
    .try_into()?;
    let body = format!(
        "<LastModified>{}</LastModified><ETag>{}</ETag>",
        object.written_at.timestamp(),
        escape(&object.etag())
    );
    Ok(xml(StatusCode::OK, document("CopyObjectResult", &body)))
}

async fn delete_object(
    context: &Context,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let mut conditions = buckets::conditions(headers)?;
    conditions.if_none_match = None;
    let operation = BucketOperation::Delete {
        key: key.to_owned(),
        conditions,
    };
    buckets::operate(context, bucket, operation).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn delete_objects(context: &Context, bucket: &Name, body: Body) -> Result<Response> {
    let body = body::to_bytes(body, MAX_DELETE_BYTES)
        .await
        .map_err(|error| {
            Error::invalid("the list of keys to delete is too long").with_source(error)
        })?;
    let request = String::from_utf8(body.to_vec())
        .map_err(|error| Error::invalid("the request is not UTF-8").with_source(error))?;
    let quiet = element(&request, "Quiet").is_some_and(|quiet| quiet.trim() == "true");
    let objects = elements(&request, "Object");
    if objects.len() > MAX_DELETE_KEYS {
        return Err(Error::invalid(format!(
            "a request deletes at most {MAX_DELETE_KEYS} keys"
        )));
    }

    let mut answer = String::new();
    for object in objects {
        let key = unescape(&element(object, "Key").unwrap_or_default())?;
        let conditions = bucket::Conditions {
            if_match: element(object, "ETag")
                .map(|etag| parse_etag(&unescape(&etag)?).map_err(Error::from))
                .transpose()?,
            if_none_match: None,
        };
        let operation = BucketOperation::Delete {
            key: key.clone(),
            conditions,
        };
        match buckets::operate(context, bucket, operation).await {
            Ok(_) if quiet => {}
            Ok(_) => {
                let _ = write!(answer, "<Deleted><Key>{}</Key></Deleted>", escape(&key));
            }
            Err(error) => {
                let (_, code) = code(&error, true);
                let _ = write!(
                    answer,
                    "<Error><Key>{}</Key><Code>{code}</Code><Message>{}</Message></Error>",
                    escape(&key),
                    escape(&error.to_string())
                );
            }
        }
    }
    Ok(xml(StatusCode::OK, document("DeleteResult", &answer)))
}

fn create_multipart(
    context: &Context,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    let description = description(key, headers)?;
    let upload = UploadId::new();
    {
        let mut multiparts = lock(&context.gateway.multiparts.0);
        if multiparts.len() >= MAX_MULTIPARTS {
            return Err(Error::busy("too many multipart uploads are in progress"));
        }

        multiparts.insert(
            upload,
            Multipart {
                attempt: context.attempt.instance.attempt,
                bucket: bucket.clone(),
                key: description.key,
                content_type: description.content_type,
                metadata: description.metadata,
                parts: BTreeMap::new(),
            },
        );
    }

    let body = format!(
        "<Bucket>{}</Bucket><Key>{}</Key><UploadId>{upload}</UploadId>",
        escape(bucket.as_str()),
        escape(key)
    );
    Ok(xml(
        StatusCode::OK,
        document("InitiateMultipartUploadResult", &body),
    ))
}

fn missing_upload(upload: UploadId) -> Error {
    Error::not_found(format!("upload {upload} is not here; start it again"))
}

// Checks that the upload is the attempt's own, of this key.
fn check(context: &Context, bucket: &Name, key: &str, upload: UploadId) -> Result<()> {
    let multiparts = lock(&context.gateway.multiparts.0);
    let multipart = multiparts
        .get(&upload)
        .filter(|multipart| multipart.attempt == context.attempt.instance.attempt)
        .ok_or_else(|| missing_upload(upload))?;
    if multipart.bucket != *bucket || multipart.key != key {
        return Err(Error::invalid("an upload belongs to another key"));
    }
    Ok(())
}

async fn upload_part(
    context: &Context,
    bucket: &Name,
    key: &str,
    upload: UploadId,
    number: u32,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    check(context, bucket, key, upload)?;
    let declared = buckets::declared(headers)?;
    let (digest, bytes) = buckets::upload(context, bucket, body, declared).await?;
    {
        let mut multiparts = lock(&context.gateway.multiparts.0);
        let multipart = multiparts
            .get_mut(&upload)
            .ok_or_else(|| missing_upload(upload))?;
        multipart.parts.insert(number, (digest.clone(), bytes));
    }

    let mut response = StatusCode::OK.into_response();
    response
        .headers_mut()
        .insert(header::ETAG, buckets::header_value(&etag(&digest))?);
    Ok(response)
}

fn abort(context: &Context, upload: UploadId) {
    let mut multiparts = lock(&context.gateway.multiparts.0);
    if multiparts
        .get(&upload)
        .is_some_and(|multipart| multipart.attempt == context.attempt.instance.attempt)
    {
        multiparts.remove(&upload);
    }
}

// The parts a completion lists, which must be the parts sent, in order.
fn listed(request: &str, multipart: &Multipart) -> Result<Vec<(ContentDigest, u64)>> {
    let mut parts = Vec::new();
    let mut previous = 0;
    for part in elements(request, "Part") {
        let number = element(part, "PartNumber")
            .and_then(|number| number.trim().parse::<u32>().ok())
            .ok_or_else(|| Error::invalid("a part has no number"))?;
        if number <= previous {
            return Err(Error::invalid("parts are listed in ascending order"));
        }

        previous = number;
        let (digest, bytes) = multipart
            .parts
            .get(&number)
            .ok_or_else(|| Error::invalid(format!("part {number} was not sent")))?;
        if let Some(etag) = element(part, "ETag")
            && parse_etag(&unescape(&etag)?)? != *digest
        {
            return Err(Error::invalid(format!("part {number} has another ETag")));
        }

        parts.push((digest.clone(), *bytes));
    }

    if parts.is_empty() {
        return Err(Error::invalid("a completion lists at least one part"));
    }
    Ok(parts)
}

async fn complete_multipart(
    context: &Context,
    bucket: &Name,
    key: &str,
    upload: UploadId,
    body: Body,
) -> Result<Response> {
    check(context, bucket, key, upload)?;
    let body = body::to_bytes(body, MAX_COMPLETE_BYTES)
        .await
        .map_err(|error| Error::invalid("the list of parts is too long").with_source(error))?;
    let request = String::from_utf8(body.to_vec())
        .map_err(|error| Error::invalid("the request is not UTF-8").with_source(error))?;
    let (parts, description) = {
        let multiparts = lock(&context.gateway.multiparts.0);
        let multipart = multiparts
            .get(&upload)
            .ok_or_else(|| missing_upload(upload))?;
        let description = Description {
            key: multipart.key.clone(),
            content_type: multipart.content_type.clone(),
            metadata: multipart.metadata.clone(),
            conditions: bucket::Conditions::default(),
        };
        (listed(&request, multipart)?, description)
    };
    let bytes = parts.iter().map(|(_, bytes)| bytes).sum();
    let step = BlobStep::Join {
        upload: UploadId::new(),
        parts: parts.into_iter().map(|(digest, _)| digest).collect(),
        bytes,
    };
    let BlobReply::Blob { digest, bytes } = buckets::blob(context, bucket, step).await? else {
        return Err(unexpected());
    };
    let object = buckets::commit(context, bucket, description, (digest, bytes), None).await?;
    abort(context, upload);
    let body = format!(
        "<Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag>",
        escape(bucket.as_str()),
        escape(key),
        escape(&object.etag())
    );
    Ok(xml(
        StatusCode::OK,
        document("CompleteMultipartUploadResult", &body),
    ))
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_a_path_names_a_bucket_and_a_decoded_key() -> Result {
        let target = Target::parse(
            "/reports/a%2Fb%3Fc..d%20e",
            Some("uploadId=x&partNumber=2&uploads"),
        )?;
        assert_eq!(target.bucket.as_deref(), Some("reports"));
        assert_eq!(target.key.as_deref(), Some("a/b?c..d e"));
        assert!(target.has("uploads"));
        assert_eq!(target.get("partNumber"), Some("2"));

        let target = Target::parse("/reports/a/b/", None)?;
        assert_eq!(target.key.as_deref(), Some("a/b/"));
        let service = Target::parse("/", None)?;
        assert!(service.bucket.is_none() && service.key.is_none());
        Ok(())
    }

    #[test]
    fn test_xml_text_escapes_and_unescapes() -> Result {
        let text = "a<b>&\"c'";
        assert_eq!(unescape(&escape(text))?, text);
        assert_eq!(unescape("&#x41;&#66;&amp;")?, "AB&");
        assert!(unescape("&unknown;").is_err());
        Ok(())
    }

    #[test]
    fn test_continuation_tokens_carry_any_key() -> Result {
        let key = "logs/ä ?&<x>";
        assert_eq!(untoken(&token(key))?, key);
        assert!(untoken("zz").is_err());
        Ok(())
    }

    fn multipart(parts: &[(u32, &[u8])]) -> Result<Multipart> {
        Ok(Multipart {
            attempt: AttemptId::new(),
            bucket: "reports".parse()?,
            key: "big".to_owned(),
            content_type: bucket::DEFAULT_CONTENT_TYPE.to_owned(),
            metadata: BTreeMap::new(),
            parts: parts
                .iter()
                .map(|(number, content)| {
                    let bytes = capsid_core::len_u64(content.len());
                    (*number, (ContentDigest::of(content), bytes))
                })
                .collect(),
        })
    }

    fn completion(parts: &[(u32, &[u8])]) -> String {
        let mut body = String::from("<CompleteMultipartUpload xmlns=\"x\">");
        for (number, content) in parts {
            let _ = write!(
                body,
                "<Part><ETag>{}</ETag><PartNumber>{number}</PartNumber></Part>",
                escape(&etag(&ContentDigest::of(content)))
            );
        }
        body.push_str("</CompleteMultipartUpload>");
        body
    }

    #[test]
    fn test_a_completion_lists_the_sent_parts_in_order() -> Result {
        let sent = multipart(&[(1, b"one"), (2, b"two"), (3, b"three")])?;
        let parts = listed(&completion(&[(1, b"one"), (3, b"three")]), &sent)?;
        assert_eq!(
            parts,
            [
                (ContentDigest::of(b"one"), 3),
                (ContentDigest::of(b"three"), 5)
            ]
        );
        assert!(listed(&completion(&[(2, b"two"), (1, b"one")]), &sent).is_err());
        assert!(listed(&completion(&[(4, b"four")]), &sent).is_err());
        assert!(listed(&completion(&[(1, b"two")]), &sent).is_err());
        assert!(listed(&completion(&[]), &sent).is_err());
        Ok(())
    }

    #[test]
    fn test_a_delete_request_names_its_keys() -> Result {
        let request = "<Delete><Quiet>true</Quiet><Object><Key>a&amp;b</Key></Object><Object><Key>c</Key><ETag>\"x\"</ETag></Object></Delete>";
        let objects = elements(request, "Object");
        assert_eq!(objects.len(), 2);
        assert_eq!(
            unescape(&element(objects[0], "Key").unwrap_or_default())?,
            "a&b"
        );
        assert_eq!(element(request, "Quiet").as_deref(), Some("true"));
        Ok(())
    }
}
