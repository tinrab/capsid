use std::{collections::BTreeMap, str::FromStr, time::Duration};

use capsid_core::{
    Category, OCTET_STREAM, named_enum, range,
    units::{MIB, SECOND_MS},
};
use capsid_protocol::{ContentDigest, name::NameRule};
use serde::{Deserialize, Serialize};

use crate::{
    BucketId, CustomObjectId, Name, NodeId, ProjectId, RequestId, Validate,
    access::Principal,
    binding::{check_bindings, parse_binding},
    error::{Error, Result},
    time::UnixMillis,
};

// Across the cluster; a project other than `default` gets an eighth unless
// its quota says otherwise.
pub(crate) const MAX_BUCKETS: u64 = 4_096;

// Every object of a project is a row of the controllers' database.
pub const MAX_OBJECTS: u64 = 1_000_000;

const MAX_KEY_BYTES: usize = 1_024;

// Names and values of an object's metadata together, as S3 allows.
const MAX_METADATA_BYTES: usize = 2_048;

const MAX_CONTENT_TYPE_BYTES: usize = 256;

pub const MAX_LIST: u32 = 1_000;

// The most objects that one request deletes.
pub const MAX_DELETE: usize = 1_000;

// Unfinished uploads of one project on the leader, parts included.
pub const MAX_UPLOADS: usize = 64;

pub const MAX_PARTS: u32 = 10_000;

// What one request of an upload carries.
pub const PIECE_BYTES: u64 = 8 * MIB;

pub const DEFAULT_CONTENT_TYPE: &str = OCTET_STREAM;

// User metadata travels in headers with this prefix, as S3's does with
// `x-amz-meta-`.
pub const METADATA_HEADER_PREFIX: &str = "x-capsid-meta-";

// The most workers that hold one blob.
pub const HOLDERS: usize = 3;

pub const NO_HOLDERS: &str = "no worker can hold the bytes of objects yet";

// A holder that the leader hasn't heard from for this long no longer counts,
// and the blobs it held get another.
pub const BLOB_GONE_MS: u64 = 60 * SECOND_MS;

// A worker reads each of its copies again once in this many hours, an equal
// share of them every hour, and compares them with their digests.
pub const CHECK_HOURS: u32 = 30 * 24;

// A write waits this long for a majority of its blob's holders to hold it,
// and a second more for each `MAJORITY_RATE` bytes.
const MAJORITY_TIMEOUT: Duration = Duration::from_secs(60);

const MAJORITY_RATE: u64 = 4 * MIB;

// S3's names have at least three characters, so no bucket is named `v1`
// and the guest API's own paths never look like a bucket's.
const MIN_NAME_BYTES: usize = 3;

const BUCKET_NAME: NameRule = NameRule::dns_label("a bucket's name").at_least(MIN_NAME_BYTES);

pub fn majority_wait(bytes: u64) -> Duration {
    MAJORITY_TIMEOUT + Duration::from_secs(bytes / MAJORITY_RATE)
}

pub fn validate_name(name: &Name) -> Result<()> {
    Ok(BUCKET_NAME.validate(name.as_str())?)
}

pub fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY_BYTES || key.contains('\0') {
        return Err(Error::invalid(format!(
            "an object's key has 1 to {MAX_KEY_BYTES} bytes and no NUL"
        )));
    }
    Ok(())
}

pub fn validate_metadata(content_type: &str, metadata: &BTreeMap<String, String>) -> Result<()> {
    if content_type.is_empty()
        || content_type.len() > MAX_CONTENT_TYPE_BYTES
        || !content_type
            .bytes()
            .all(|byte| (b' '..=b'~').contains(&byte))
    {
        return Err(Error::invalid("an object's content type is invalid"));
    }

    let mut bytes = 0;
    for (name, value) in metadata {
        let token = !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-');
        if !token || !value.bytes().all(|byte| (b' '..=b'~').contains(&byte)) {
            return Err(Error::invalid(
                "an object's metadata names are lowercase letters, digits, and hyphens, and values are printable ASCII",
            ));
        }

        bytes += name.len() + value.len();
    }

    if bytes > MAX_METADATA_BYTES {
        return Err(Error::invalid(format!(
            "an object's metadata has at most {MAX_METADATA_BYTES} bytes"
        )));
    }
    Ok(())
}

// The quoted hex of the object's SHA-256, as S3 quotes its ETags.
pub fn etag(digest: &ContentDigest) -> String {
    format!("\"{}\"", digest.hex())
}

pub fn parse_etag(value: &str) -> Result<ContentDigest> {
    let value = value.trim();
    let value = value.strip_prefix("W/").unwrap_or(value);
    let hex = value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value);
    ContentDigest::from_hex(hex).map_err(|error| {
        Error::invalid("an ETag is the quoted SHA-256 of an object").with_source(error)
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Bucket {
    pub id: BucketId,

    pub project: ProjectId,

    pub name: Name,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Object {
    pub bucket: BucketId,

    pub key: String,

    pub digest: ContentDigest,

    pub bytes: u64,

    pub content_type: String,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,

    pub written_at: UnixMillis,

    // The request that wrote it, so that a retry of that write knows it
    // succeeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,
}

impl Object {
    pub fn etag(&self) -> String {
        etag(&self.digest)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", content = "digest", rename_all = "snake_case")]
pub enum NoneMatch {
    // `If-None-Match: *`: no object has the key.
    Any,

    Digest(ContentDigest),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Conditions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_match: Option<ContentDigest>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_none_match: Option<NoneMatch>,
}

impl Conditions {
    pub fn is_empty(&self) -> bool {
        self.if_match.is_none() && self.if_none_match.is_none()
    }

    // From the values of `If-Match` and `If-None-Match`; a list in either keeps
    // its first ETag.
    pub fn parse(if_match: Option<&str>, if_none_match: Option<&str>) -> Result<Self> {
        let first = |value: &str| {
            value
                .split(',')
                .next()
                .unwrap_or_default()
                .trim()
                .to_owned()
        };
        Ok(Self {
            if_match: if_match
                .map(|value| parse_etag(&first(value)))
                .transpose()?,
            if_none_match: if_none_match
                .map(|value| match first(value).as_str() {
                    "*" => Ok(NoneMatch::Any),
                    etag => parse_etag(etag).map(NoneMatch::Digest),
                })
                .transpose()?,
        })
    }

    // Whether a write or a delete may replace what the key holds now.
    pub fn admit_write(&self, current: Option<&Object>) -> Result<()> {
        if let Some(expected) = &self.if_match
            && current.is_none_or(|object| object.digest != *expected)
        {
            return Err(Error::precondition_failed(
                "the object does not match If-Match",
            ));
        }

        match (&self.if_none_match, current) {
            (Some(NoneMatch::Any), Some(_)) => Err(Error::precondition_failed(
                "an object with this key exists already",
            )),
            (Some(NoneMatch::Digest(digest)), Some(object)) if object.digest == *digest => Err(
                Error::precondition_failed("the object matches If-None-Match"),
            ),
            _ => Ok(()),
        }
    }

    // Whether a read gets the object: a failed `If-Match` is an error, and a
    // matched `If-None-Match` means the reader has it already.
    pub fn admit_read(&self, object: &Object) -> Result<Read> {
        if let Some(expected) = &self.if_match
            && object.digest != *expected
        {
            return Err(Error::precondition_failed(
                "the object does not match If-Match",
            ));
        }

        Ok(match &self.if_none_match {
            Some(NoneMatch::Any) => Read::NotModified,
            Some(NoneMatch::Digest(digest)) if object.digest == *digest => Read::NotModified,
            _ => Read::Body,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Read {
    Body,

    NotModified,
}

// Bytes `start` through `end`, inclusive, as an HTTP range names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Range {
    pub start: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,

    // `bytes=-N`: the last N bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suffix: Option<u64>,
}

impl Range {
    // `bytes=A-B`, `bytes=A-`, or `bytes=-N`; a list of ranges reads the whole
    // object, as S3 does.
    pub fn parse(value: &str) -> Result<Option<Self>> {
        let spec = value
            .trim()
            .strip_prefix("bytes=")
            .ok_or_else(|| Error::invalid("a range is bytes=START-END"))?;
        if spec.contains(',') {
            return Ok(None);
        }

        let (start, end) = spec
            .split_once('-')
            .ok_or_else(|| Error::invalid("a range is bytes=START-END"))?;
        let number = |text: &str| {
            text.trim()
                .parse::<u64>()
                .map_err(|error| Error::invalid("a range is bytes=START-END").with_source(error))
        };
        let range = match (start.trim().is_empty(), end.trim().is_empty()) {
            (true, false) => Self {
                start: 0,
                end: None,
                suffix: Some(number(end)?),
            },
            (false, true) => Self {
                start: number(start)?,
                end: None,
                suffix: None,
            },
            (false, false) => Self {
                start: number(start)?,
                end: Some(number(end)?),
                suffix: None,
            },
            (true, true) => return Err(Error::invalid("a range is bytes=START-END")),
        };
        if range.end.is_some_and(|end| end < range.start) {
            return Err(Error::invalid("a range ends before it starts"));
        }
        Ok(Some(range))
    }

    // The first byte and the length of the range within an object of `bytes`.
    pub fn within(&self, bytes: u64) -> Result<(u64, u64)> {
        let (start, end) = match self.suffix {
            Some(0) => return Err(Error::invalid("the range is not satisfiable")),
            Some(suffix) => (bytes.saturating_sub(suffix), bytes),
            None => (
                self.start,
                self.end
                    .map_or(bytes, |end| end.saturating_add(1).min(bytes)),
            ),
        };
        if start >= bytes {
            return Err(Error::invalid("the range is not satisfiable"));
        }
        Ok((start, end - start))
    }
}

// A whole object, committed once a majority of its holders have its bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Write {
    pub key: String,

    pub digest: ContentDigest,

    pub bytes: u64,

    #[serde(default = "default_content_type")]
    pub content_type: String,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "Conditions::is_empty")]
    pub conditions: Conditions,
}

fn default_content_type() -> String {
    DEFAULT_CONTENT_TYPE.to_owned()
}

impl Validate for Write {
    fn validate(&self) -> Result<()> {
        validate_key(&self.key)?;
        validate_metadata(&self.content_type, &self.metadata)
    }
}

// Another object's bytes under a new key, with its own or new metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CopyObject {
    pub source_bucket: Name,

    pub source_key: String,

    pub key: String,

    // Replaces the source's content type and metadata when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<BTreeMap<String, String>>,

    #[serde(default, skip_serializing_if = "Conditions::is_empty")]
    pub conditions: Conditions,
}

impl Validate for CopyObject {
    fn validate(&self) -> Result<()> {
        validate_key(&self.source_key)?;
        validate_key(&self.key)?;
        validate_metadata(
            self.content_type.as_deref().unwrap_or(DEFAULT_CONTENT_TYPE),
            self.metadata.as_ref().unwrap_or(&BTreeMap::new()),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ListQuery {
    #[serde(default)]
    pub prefix: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delimiter: Option<String>,

    // Lists keys after this one; a listing's `next` goes here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

impl Validate for ListQuery {
    fn validate(&self) -> Result<()> {
        if self.prefix.len() > MAX_KEY_BYTES
            || self
                .after
                .as_ref()
                .is_some_and(|after| after.len() > MAX_KEY_BYTES)
        {
            return Err(Error::invalid(format!(
                "a prefix or key has at most {MAX_KEY_BYTES} bytes"
            )));
        }

        if self
            .delimiter
            .as_ref()
            .is_some_and(|delimiter| delimiter.is_empty() || delimiter.len() > MAX_KEY_BYTES)
        {
            return Err(Error::invalid(format!(
                "a delimiter has 1 to {MAX_KEY_BYTES} bytes"
            )));
        }

        if let Some(limit) = self.limit {
            range::check("limit", limit, 1..=MAX_LIST)?;
        }
        Ok(())
    }
}

impl ListQuery {
    pub fn limit(&self) -> u32 {
        self.limit.unwrap_or(MAX_LIST)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Listing {
    pub objects: Vec<Object>,

    // Keys up to and including the delimiter after the prefix, each once.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefixes: Vec<String>,

    // Where the next page starts, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

// The entry of a ledger's shard that dropped a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Dropped {
    pub ledger: Name,

    #[serde(default)]
    pub shard: u32,

    pub index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeleteRequest {
    pub keys: Vec<String>,

    // The objects go once nobody can be before this entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Dropped>,
}

// An object that wasn't deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Refused {
    pub key: String,

    pub failure: Category,

    pub reason: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Deletion {
    pub deleted: u64,

    // Those that go later, for the entry in `after`.
    #[serde(default)]
    pub waiting: u64,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub refused: Vec<Refused>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub bucket: Bucket,

    pub objects: u64,

    pub bytes: u64,

    // How many of the objects can't be read now, since no live worker holds
    // their bytes.
    pub unreadable: u64,

    // The object of a kind that owns it, which it goes with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<CustomObjectId>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "BucketAccess"))]
    pub enum Access {
        Read = "read",
        #[default]
        Write = "write",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "BucketBinding"))]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: Name,

    pub access: Access,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<BucketId>,
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access): (Name, Access) = parse_binding(value)?;
        validate_name(&name)?;
        Ok(Self {
            name,
            access,
            bucket: None,
        })
    }
}

impl Binding {
    pub fn validate_all<'a>(bindings: impl IntoIterator<Item = &'a Self>) -> Result<()> {
        let mut names = Vec::new();
        for binding in bindings {
            validate_name(&binding.name)?;
            names.push(&binding.name);
        }
        check_bindings("bucket", names)
    }
}

// A piece of a blob whose digest the sender knows, from `offset`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Piece {
    pub digest: ContentDigest,

    pub bytes: u64,

    pub offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub name: Name,
}

// Writes an object whose blob was sent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,

    pub write: Write,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CopyRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<RequestId>,

    pub copy: CopyObject,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct KeyQuery {
    pub key: String,

    // The ETag a delete or a read requires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub if_match: Option<String>,
}

// A blob that the leader asks a worker to copy from the workers that hold it,
// to replace a holder that was lost.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct BlobCopy {
    pub project: ProjectId,

    pub digest: ContentDigest,

    pub bytes: u64,

    pub sources: Vec<NodeId>,
}

// A blob a worker holds, as it reports one it copied or asks whether to keep
// one.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HeldBlob {
    pub project: ProjectId,

    pub digest: ContentDigest,
}

#[cfg(test)]
mod tests;
