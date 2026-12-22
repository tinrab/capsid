use std::{
    collections::{BTreeMap, BTreeSet},
    net::IpAddr,
    num::NonZeroU16,
};

use capsid_core::{Failure, named_enum, range, string_newtype};
use capsid_host::net::hop;
use capsid_model::{NAME, PolicyReference, RequestId, SecretReference, Validate};
use hyper::{Uri, header::HeaderValue};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

const MAX_HOSTNAME_BYTES: usize = 253;

const MAX_LABEL_BYTES: usize = 63;

const MAX_CONCURRENT: u16 = 64;

const MAX_REQUESTS: u64 = 1_000_000;

const MAX_BYTES: u64 = 1 << 40;

const MAX_LIFETIME_SECONDS: u32 = 3600;

const MAX_BROKERS: usize = 8;

const MAX_PERMISSIONS: usize = 128;

const MAX_PASS_THROUGH_HEADERS: usize = 16;

const MAX_HEADER_NAME_BYTES: usize = 64;

const MAX_CREDENTIAL_PREFIX_BYTES: usize = 64;

const MAX_METHODS: usize = 8;

const MAX_PATHS: usize = 64;

const MAX_PATH_BYTES: usize = 2048;

string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
    pub struct Hostname(String);
    error = Error;
}

impl Hostname {
    pub fn create(value: impl Into<String>) -> Result<Self> {
        let mut value = value.into();
        if value.len() > MAX_HOSTNAME_BYTES || !value.is_ascii() || !value.contains('.') {
            return Err(Error::invalid("expected an exact ASCII DNS hostname"));
        }

        for label in value.split('.') {
            if label.is_empty()
                || label.len() > MAX_LABEL_BYTES
                || !label.as_bytes()[0].is_ascii_alphanumeric()
                || !label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                || !label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            {
                return Err(Error::invalid("invalid DNS hostname label"));
            }
        }

        // Numeric final labels admit noncanonical IPv4 spellings in URL parsers.
        if value
            .rsplit('.')
            .next()
            .is_none_or(|label| !label.as_bytes()[0].is_ascii_alphabetic())
            || value.parse::<IpAddr>().is_ok()
        {
            return Err(Error::invalid("IP destinations are not hostname policies"));
        }

        value.make_ascii_lowercase();
        Ok(Self(value))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub host: Hostname,

    pub port: NonZeroU16,
}

impl Destination {
    pub fn authority(value: &str, default: Option<NonZeroU16>) -> Result<Self> {
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => {
                let parsed = port.parse::<NonZeroU16>().map_err(|error| {
                    Error::invalid("invalid destination port").with_source(error)
                })?;
                if parsed.to_string() != port {
                    return Err(Error::invalid("destination port must be canonical decimal"));
                }
                (host, parsed)
            }
            None => (
                value,
                default.ok_or_else(|| Error::invalid("explicit port required"))?,
            ),
        };
        Ok(Self {
            host: Hostname::create(host)?,
            port,
        })
    }

    pub(crate) fn http_target(target: &str, host: &str) -> Result<Self> {
        let uri: Uri = target
            .parse()
            .map_err(|error| Error::invalid("invalid HTTP target").with_source(error))?;
        if uri.scheme_str() != Some("http") || target.contains('#') {
            return Err(Error::invalid(
                "forward proxy requires an absolute HTTP target",
            ));
        }

        let default = NonZeroU16::new(80);
        let destination = Self::authority(
            uri.authority()
                .ok_or_else(|| Error::invalid("missing HTTP authority"))?
                .as_str(),
            default,
        )?;
        if Self::authority(host, default)? != destination {
            return Err(Error::invalid("conflicting HTTP authorities"));
        }
        Ok(destination)
    }

    // What the `Host` header of a request to it says.
    pub(crate) fn host_header(&self) -> Result<HeaderValue> {
        HeaderValue::from_str(&format!("{}:{}", self.host, self.port)).map_err(|error| {
            Error::internal("a destination does not fit a Host header").with_source(error)
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub request_id: RequestId,

    pub expected: Option<PolicyReference>,

    pub definition: Definition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    pub reference: PolicyReference,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "spec",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Definition {
    Policy(Policy),

    Broker(BrokerRoute),
}

// The model's `Valid` holds a definition, so its error crosses as a failure
// that keeps the egress error's category and message.
impl Validate for Definition {
    fn validate(&self) -> capsid_model::Result<()> {
        match self {
            Self::Policy(policy) => policy.validate(),
            Self::Broker(route) => route.validate(),
        }
        .map_err(|error| capsid_model::Error::Failure(Failure::wrap(error)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub name: String,

    pub reference: PolicyReference,

    pub definition: Definition,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub enum Operation {
        Http = "http",
        Connect = "connect",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permission {
    pub destination: Destination,

    pub operation: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    pub concurrent: u16,

    pub requests: u64,

    pub bytes: u64,

    pub lifetime_seconds: u32,

    pub idle_seconds: u32,
}

impl Limits {
    pub fn validate(&self) -> Result<()> {
        range::check("concurrent", self.concurrent, 1..=MAX_CONCURRENT)?;
        range::check("requests", self.requests, 1..=MAX_REQUESTS)?;
        range::check("bytes", self.bytes, 1..=MAX_BYTES)?;
        range::check(
            "lifetime_seconds",
            self.lifetime_seconds,
            1..=MAX_LIFETIME_SECONDS,
        )?;
        Ok(range::check(
            "idle_seconds",
            self.idle_seconds,
            1..=self.lifetime_seconds,
        )?)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub permissions: Vec<Permission>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub brokers: BTreeMap<String, PolicyReference>,

    pub limits: Limits,
}

impl Policy {
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        if self.brokers.len() > MAX_BROKERS {
            return Err(Error::invalid(
                "too many broker routes in restricted policy",
            ));
        }

        let mut references = BTreeSet::new();
        for (name, reference) in &self.brokers {
            NAME.validate(name)?;
            if !reference.is_valid() || !references.insert((reference.id, reference.revision)) {
                return Err(Error::invalid("invalid or aliased broker revision"));
            }
        }

        if self.permissions.len() > MAX_PERMISSIONS {
            return Err(Error::invalid("too many restricted destinations"));
        }

        if has_duplicates(&self.permissions) {
            return Err(Error::invalid(
                "duplicate restricted destination permission",
            ));
        }
        Ok(())
    }

    pub fn permits(&self, destination: &Destination, operation: Operation) -> bool {
        self.permissions
            .iter()
            .any(|p| p.destination == *destination && p.operation == operation)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerRoute {
    pub upstream: Destination,

    pub methods: Vec<String>,

    pub paths: Vec<String>,

    pub secret: SecretReference,

    pub credential_header: String,

    pub credential_prefix: String,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub request_headers: Vec<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub response_headers: Vec<String>,

    pub limits: Limits,
}

const RESERVED_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "x-api-key",
    "cookie",
    "set-cookie",
    "www-authenticate",
    "proxy-authenticate",
    "host",
    "forwarded",
    "via",
    "location",
    "x-original-url",
    "x-rewrite-url",
    "trailer",
    "content-length",
];

fn validate_headers(names: &[String], credential: &str) -> Result<()> {
    if names.len() > MAX_PASS_THROUGH_HEADERS {
        return Err(Error::invalid("too many broker pass-through headers"));
    }

    if has_duplicates(names) {
        return Err(Error::invalid("duplicate broker pass-through header"));
    }

    for name in names {
        if name.is_empty()
            || name.len() > MAX_HEADER_NAME_BYTES
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || name == credential
            || RESERVED_HEADERS.contains(&name.as_str())
            || hop::is_hop_by_hop(name)
            || ["proxy-", "x-forwarded-", "sec-"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            return Err(Error::invalid(
                "broker pass-through headers must be lowercase names that carry no credentials or routing",
            ));
        }
    }
    Ok(())
}

impl BrokerRoute {
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        if !self.secret.is_valid() {
            return Err(Error::invalid("invalid broker secret reference"));
        }

        if !matches!(
            self.credential_header.as_str(),
            "authorization" | "x-api-key"
        ) || self.credential_prefix.len() > MAX_CREDENTIAL_PREFIX_BYTES
            || !self
                .credential_prefix
                .bytes()
                .all(|b| (32..=126).contains(&b))
        {
            return Err(Error::invalid("invalid broker credential mapping"));
        }

        validate_headers(&self.request_headers, &self.credential_header)?;
        validate_headers(&self.response_headers, &self.credential_header)?;
        if self.methods.is_empty()
            || self.methods.len() > MAX_METHODS
            || self.paths.is_empty()
            || self.paths.len() > MAX_PATHS
        {
            return Err(Error::invalid("invalid broker method/path count"));
        }

        for method in &self.methods {
            if !matches!(
                method.as_str(),
                "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
            ) {
                return Err(Error::invalid("unsupported broker method"));
            }
        }

        for path in &self.paths {
            if !path.starts_with('/')
                || path.starts_with("//")
                || path.len() > MAX_PATH_BYTES
                || !path
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/-._~".contains(&b))
                || path.split('/').any(|part| matches!(part, "." | ".."))
            {
                return Err(Error::invalid(
                    "broker paths must be exact unambiguous origin paths",
                ));
            }
        }

        if has_duplicates(&self.methods) || has_duplicates(&self.paths) {
            return Err(Error::invalid("duplicate broker method or path"));
        }
        Ok(())
    }
}

fn has_duplicates<T: Ord>(values: &[T]) -> bool {
    values.iter().collect::<BTreeSet<_>>().len() != values.len()
}

#[cfg(test)]
mod tests;
