use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Write as _,
    sync::{Arc, Mutex, Weak},
};

use axum::{
    body::Body,
    extract::{Request, State},
    http::{HeaderMap, Method, StatusCode, header},
    response::{IntoResponse, Response},
};
use capsid_core::{
    Category, encoding,
    sync::lock,
    units::{MIB, bytes_usize},
};
use capsid_error::{Error, Result};
use capsid_host::net::read_body;
use capsid_model::{
    AttemptId, Name, NodeId, UploadId,
    bucket::{
        Conditions, CopyObject, Deletion, ListQuery, Listing, MAX_LIST, MAX_PARTS, Object, etag,
        parse_etag,
    },
};
use capsid_protocol::{ContentDigest, guest::PATH_PREFIX, reason};
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};

use crate::{
    BlobAdmission, BucketOperation,
    blobs::{self, BlobReply, BlobStep},
    gateway::{
        Context, UNKNOWN_ENDPOINT,
        buckets::{self, Description, Uploaded},
    },
    objects,
};

const NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";

const XML_CONTENT_TYPE: &str = "application/xml";

const METADATA_PREFIX: &str = "x-amz-meta-";

const COPY_SOURCE: &str = "x-amz-copy-source";

const METADATA_DIRECTIVE: &str = "x-amz-metadata-directive";

const CONTENT_SHA256: &str = "x-amz-content-sha256";

// A `DeleteObjects` body names at most 1,000 keys of up to 1 KiB, escaped.
const MAX_DELETE_BYTES: usize = bytes_usize(8 * MIB);

// A `CompleteMultipartUpload` body lists up to 10,000 parts.
const MAX_COMPLETE_BYTES: usize = bytes_usize(2 * MIB);

// Uploads in progress across the guests of this worker, and of one attempt,
// so that one guest cannot take them all.
const MAX_MULTIPARTS: usize = 1_024;

const MAX_ATTEMPT_MULTIPARTS: usize = 64;

// A multipart upload's object, its holders, and the parts sent so far, whose
// blobs are on the first of its holders, so a new leader loses none of them.
struct Multipart {
    attempt: AttemptId,

    bucket: Name,

    description: Description,

    holders: Vec<NodeId>,

    parts: BTreeMap<u32, (ContentDigest, u64)>,

    // Goes when the attempt is served no longer.
    owner: Weak<dyn Any + Send + Sync>,
}

#[derive(Default)]
pub(crate) struct Multiparts(Mutex<HashMap<UploadId, Multipart>>);

impl Multiparts {
    fn start(&self, upload: UploadId, multipart: Multipart) -> Result<()> {
        let mut multiparts = lock(&self.0);
        multiparts.retain(|_, multipart| multipart.owner.strong_count() > 0);
        if multiparts.len() >= MAX_MULTIPARTS {
            return Err(Error::busy("too many multipart uploads are in progress"));
        }

        let attempt = multipart.attempt;
        if multiparts
            .values()
            .filter(|multipart| multipart.attempt == attempt)
            .count()
            >= MAX_ATTEMPT_MULTIPARTS
        {
            return Err(Error::busy(format!(
                "a sandbox has at most {MAX_ATTEMPT_MULTIPARTS} multipart uploads in progress"
            )));
        }

        multiparts.insert(upload, multipart);
        Ok(())
    }

    // Runs `apply` on the upload if it is the attempt's own, of this key.
    fn with_upload<T>(
        &self,
        attempt: AttemptId,
        bucket: &Name,
        key: &str,
        upload: UploadId,
        apply: impl FnOnce(&mut Multipart) -> Result<T>,
    ) -> Result<T> {
        let mut multiparts = lock(&self.0);
        let multipart = multiparts
            .get_mut(&upload)
            .filter(|multipart| multipart.attempt == attempt)
            .ok_or_else(|| {
                Error::not_found(format!("upload {upload} is not here; start it again"))
            })?;
        if multipart.bucket != *bucket || multipart.description.key != key {
            return Err(Error::invalid("an upload belongs to another key"));
        }
        apply(multipart)
    }

    fn remove(&self, attempt: AttemptId, upload: UploadId) {
        let mut multiparts = lock(&self.0);
        if multiparts
            .get(&upload)
            .is_some_and(|multipart| multipart.attempt == attempt)
        {
            multiparts.remove(&upload);
        }
    }
}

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

// The key a listing continues after, from its continuation token, which is the
// key in hex.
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

// A request body of XML, at most `limit` bytes.
async fn xml_body(body: Body, limit: usize, what: &str) -> Result<String> {
    let body = read_body(body, limit, what)
        .await
        .map_err(|error| Error::invalid("the request's XML is unreadable").with_source(error))?;
    String::from_utf8(body.to_vec())
        .map_err(|error| Error::invalid("the request is not UTF-8").with_source(error))
}

fn document(root: &str, body: &str) -> String {
    format!("{DECLARATION}<{root} xmlns=\"{NAMESPACE}\">{body}</{root}>")
}

fn xml(status: StatusCode, body: String) -> Response {
    (status, [(header::CONTENT_TYPE, XML_CONTENT_TYPE)], body).into_response()
}

fn with_etag(etag: &str) -> Result<Response> {
    let mut response = StatusCode::OK.into_response();
    response
        .headers_mut()
        .insert(header::ETAG, objects::header_value(etag)?);
    Ok(response)
}

// S3's code and status for an error; a missing record is a key or a bucket
// as the request names one.
fn code(category: Category, object: bool) -> (StatusCode, &'static str) {
    match category {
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
    let (status, code) = code(error.category(), target.key.is_some());
    let mut body = format!(
        "<Code>{code}</Code><Message>{}</Message>",
        escape(&reason::of(error))
    );
    if let Some(bucket) = &target.bucket {
        let _ = write!(body, "<BucketName>{}</BucketName>", escape(bucket));
    }

    if let Some(key) = &target.key {
        let _ = write!(body, "<Key>{}</Key>", escape(key));
    }
    xml(status, format!("{DECLARATION}<Error>{body}</Error>"))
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
    let (parts, body) = request.into_parts();
    let (method, headers) = (parts.method, parts.headers);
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
                "bucket changes; create buckets with `capsid bucket create`",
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
            buckets::read(&context, bucket, key, &headers, METADATA_PREFIX).await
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
            let attempt = context.attempt.instance.attempt;
            context.gateway.multiparts.remove(attempt, upload);
            Ok(StatusCode::NO_CONTENT.into_response())
        }
        (Method::DELETE, None) => delete_object(&context, &bucket, key, &headers).await,
        (Method::POST, None) if target.has("uploads") => {
            create_multipart(&context, &bucket, key, &headers).await
        }
        (Method::POST, Some(upload)) => {
            complete_multipart(&context, &bucket, key, upload, &headers, body).await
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
        let operation = BucketOperation::List {
            query: query.clone(),
        };
        buckets::operate(context, bucket, operation).await?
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
            encoding::hex(next.as_bytes())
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

async fn put_object(
    context: &Arc<Context>,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let description = buckets::description(key, headers, METADATA_PREFIX)?;
    let declared = buckets::declared(headers)?;
    let object = buckets::write(context, bucket, description, body, declared, None).await?;
    with_etag(&object.etag())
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
    let target = buckets::description(key, headers, METADATA_PREFIX)?;
    let copy = CopyObject {
        source_bucket: buckets::name(source_bucket)?,
        source_key: source_key.to_owned(),
        key: target.key,
        content_type: replace.then_some(target.content_type),
        metadata: replace.then_some(target.metadata),
        conditions: target.conditions,
    };
    let operation = BucketOperation::Copy {
        request: None,
        copy,
    };
    let object: Object = buckets::operate(context, bucket, operation).await?;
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
    let mut conditions = objects::conditions(headers, None)?;
    conditions.if_none_match = None;
    let operation = BucketOperation::Delete {
        key: key.to_owned(),
        conditions,
    };
    let _: Option<Object> = buckets::operate(context, bucket, operation).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn delete_objects(context: &Context, bucket: &Name, body: Body) -> Result<Response> {
    let request = xml_body(body, MAX_DELETE_BYTES, "the list of keys to delete").await?;
    let quiet = element(&request, "Quiet").is_some_and(|quiet| quiet.trim() == "true");
    let objects = elements(&request, "Object");
    let objects: Vec<(String, Conditions)> = objects
        .into_iter()
        .map(|object| {
            let key = unescape(&element(object, "Key").unwrap_or_default())?;
            let conditions = Conditions {
                if_match: element(object, "ETag")
                    .map(|etag| parse_etag(&unescape(&etag)?).map_err(Error::from))
                    .transpose()?,
                if_none_match: None,
            };
            Ok((key, conditions))
        })
        .collect::<Result<_>>()?;
    let operation = BucketOperation::DeleteMany {
        objects: objects.clone(),
        after: None,
    };
    let deletion: Deletion = buckets::operate(context, bucket, operation).await?;
    let refused: BTreeSet<&str> = deletion
        .refused
        .iter()
        .map(|refused| refused.key.as_str())
        .collect();
    let mut answer = String::new();
    for (key, _) in &objects {
        if !quiet && !refused.contains(key.as_str()) {
            let _ = write!(answer, "<Deleted><Key>{}</Key></Deleted>", escape(key));
        }
    }

    for refused in &deletion.refused {
        let (_, code) = code(refused.failure, true);
        let _ = write!(
            answer,
            "<Error><Key>{}</Key><Code>{code}</Code><Message>{}</Message></Error>",
            escape(&refused.key),
            escape(&refused.reason)
        );
    }
    Ok(xml(StatusCode::OK, document("DeleteResult", &answer)))
}

async fn create_multipart(
    context: &Arc<Context>,
    bucket: &Name,
    key: &str,
    headers: &HeaderMap,
) -> Result<Response> {
    // The conditions that count are the completion's.
    let description = Description {
        conditions: Conditions::default(),
        ..buckets::description(key, headers, METADATA_PREFIX)?
    };
    let upload = UploadId::new();
    let admission = BlobAdmission::Upload {
        upload,
        bytes: None,
    };
    let admitted = buckets::admit(context, bucket, admission).await?;
    let multipart = Multipart {
        attempt: context.attempt.instance.attempt,
        bucket: bucket.clone(),
        description,
        holders: admitted.holders,
        parts: BTreeMap::new(),
        owner: Arc::downgrade(&context.attempt) as Weak<dyn Any + Send + Sync>,
    };
    context.gateway.multiparts.start(upload, multipart)?;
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

async fn upload_part(
    context: &Arc<Context>,
    bucket: &Name,
    key: &str,
    upload: UploadId,
    number: u32,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let multiparts = &context.gateway.multiparts;
    let attempt = context.attempt.instance.attempt;
    let holders = multiparts.with_upload(attempt, bucket, key, upload, |multipart| {
        Ok(multipart.holders.clone())
    })?;
    let declared = buckets::declared(headers)?;
    let Uploaded { digest, bytes, .. } =
        buckets::upload(context, bucket, body, declared, Some(holders)).await?;
    let tag = etag(&digest);
    multiparts.with_upload(attempt, bucket, key, upload, |multipart| {
        multipart.parts.insert(number, (digest, bytes));
        Ok(())
    })?;
    with_etag(&tag)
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
    context: &Arc<Context>,
    bucket: &Name,
    key: &str,
    upload: UploadId,
    headers: &HeaderMap,
    body: Body,
) -> Result<Response> {
    let multiparts = &context.gateway.multiparts;
    let attempt = context.attempt.instance.attempt;
    multiparts.with_upload(attempt, bucket, key, upload, |_| Ok(()))?;
    let request = xml_body(body, MAX_COMPLETE_BYTES, "the list of parts").await?;
    let (parts, description, holders) =
        multiparts.with_upload(attempt, bucket, key, upload, |multipart| {
            Ok((
                listed(&request, multipart)?,
                multipart.description.clone(),
                multipart.holders.clone(),
            ))
        })?;
    let description = Description {
        conditions: objects::conditions(headers, None)?,
        ..description
    };
    let total = parts.iter().map(|(_, bytes)| bytes).sum();
    let joined = UploadId::new();
    let admission = BlobAdmission::Upload {
        upload: joined,
        bytes: Some(total),
    };
    let (admitted, mut transfer) = buckets::begin(context, bucket, admission).await?;
    let first = buckets::first(&holders)?;
    let join = BlobStep::Join {
        upload: joined,
        parts: parts.into_iter().map(|(digest, _)| digest).collect(),
    };
    let BlobReply::Blob { digest, bytes } = transfer.step(first, admitted.most, join).await? else {
        return Err(Error::unexpected_reply(blobs::HOLDER));
    };
    let uploaded = Uploaded {
        holders,
        digest,
        bytes,
    };
    let object = buckets::commit(context, bucket, description, uploaded, None).await?;
    multiparts.remove(attempt, upload);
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
