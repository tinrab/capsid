use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::{self, Display, Formatter},
    io,
    net::IpAddr,
    num::{NonZeroU16, NonZeroU64},
    str::FromStr,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    domain::{RequestId, SecretReference},
    error::Error,
};

pub(crate) fn invalid(message: &'static str) -> io::Error {
    Error::invalid(message).into()
}

pub fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(invalid(
            "name must contain 1..64 ASCII letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Hostname(String);

impl Hostname {
    pub fn parse(value: &str) -> io::Result<Self> {
        if value.len() > 253 || !value.is_ascii() || !value.contains('.') {
            return Err(invalid("expected an exact ASCII DNS hostname"));
        }

        for label in value.split('.') {
            if label.is_empty()
                || label.len() > 63
                || !label.as_bytes()[0].is_ascii_alphanumeric()
                || !label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                || !label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            {
                return Err(invalid("invalid DNS hostname label"));
            }
        }

        // Numeric final labels admit noncanonical IPv4 spellings in URL parsers.
        if value
            .rsplit('.')
            .next()
            .is_none_or(|label| !label.as_bytes()[0].is_ascii_alphabetic())
            || value.parse::<IpAddr>().is_ok()
        {
            return Err(invalid("IP destinations are not hostname policies"));
        }
        Ok(Self(value.to_ascii_lowercase()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Hostname {
    type Error = io::Error;

    fn try_from(value: String) -> io::Result<Self> {
        Self::parse(&value)
    }
}

impl From<Hostname> for String {
    fn from(value: Hostname) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    pub host: Hostname,

    pub port: NonZeroU16,
}

impl Destination {
    pub fn authority(value: &str, default: Option<NonZeroU16>) -> io::Result<Self> {
        let (host, port) = match value.split_once(':') {
            Some((host, port)) => {
                let parsed = port
                    .parse::<NonZeroU16>()
                    .map_err(|_| invalid("invalid destination port"))?;
                if parsed.to_string() != port {
                    return Err(invalid("destination port must be canonical decimal"));
                }
                (host, parsed)
            }
            None => (
                value,
                default.ok_or_else(|| invalid("explicit port required"))?,
            ),
        };
        Ok(Self {
            host: Hostname::parse(host)?,
            port,
        })
    }

    pub fn http_target(target: &str, host: &str) -> io::Result<Self> {
        let uri: hyper::Uri = target.parse().map_err(|_| invalid("invalid HTTP target"))?;
        if uri.scheme_str() != Some("http") || target.contains('#') {
            return Err(invalid("forward proxy requires an absolute HTTP target"));
        }

        let default = NonZeroU16::new(80);
        let destination = Self::authority(
            uri.authority()
                .ok_or_else(|| invalid("missing HTTP authority"))?
                .as_str(),
            default,
        )?;
        if Self::authority(host, default)? != destination {
            return Err(invalid("conflicting HTTP authorities"));
        }
        Ok(destination)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    pub id: Uuid,

    pub revision: NonZeroU64,
}

impl Display for Reference {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.id, self.revision)
    }
}

impl FromStr for Reference {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        let (id, revision) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("expected UUID:REVISION"))?;
        let id = Uuid::parse_str(id).map_err(|_| Error::invalid("invalid network identity"))?;
        let revision: NonZeroU64 = revision
            .parse()
            .map_err(|_| Error::invalid("invalid network revision"))?;
        if id.is_nil() || revision.get() > i64::MAX as u64 {
            return Err(Error::invalid("invalid network reference"));
        }
        Ok(Self { id, revision })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    pub request_id: RequestId,

    pub name: String,

    pub expected: Option<Reference>,

    pub definition: Definition,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    pub reference: Reference,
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

impl Definition {
    pub fn validate(&self) -> io::Result<()> {
        match self {
            Self::Policy(policy) => policy.validate(),
            Self::Broker(route) => route.validate(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub name: String,

    pub reference: Reference,

    pub definition: Definition,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Http,

    Connect,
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
    pub fn validate(&self) -> io::Result<()> {
        if !(1..=64).contains(&self.concurrent)
            || !(1..=1_000_000).contains(&self.requests)
            || !(1..=1_099_511_627_776).contains(&self.bytes)
            || !(1..=3600).contains(&self.lifetime_seconds)
            || self.idle_seconds == 0
            || self.idle_seconds > self.lifetime_seconds
        {
            return Err(invalid("invalid restricted-network limits"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub permissions: Vec<Permission>,

    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub brokers: BTreeMap<String, Reference>,

    pub limits: Limits,
}

impl Policy {
    pub fn validate(&self) -> io::Result<()> {
        self.limits.validate()?;
        if self.brokers.len() > 8 {
            return Err(invalid("too many broker routes in restricted policy"));
        }

        let mut references = BTreeSet::new();
        for (name, reference) in &self.brokers {
            validate_name(name)?;
            if reference.id.is_nil()
                || reference.revision.get() > i64::MAX as u64
                || !references.insert((reference.id, reference.revision))
            {
                return Err(invalid("invalid or aliased broker revision"));
            }
        }

        if self.permissions.len() > 128 {
            return Err(invalid("too many restricted destinations"));
        }

        let unique: BTreeSet<_> = self.permissions.iter().collect();
        if unique.len() != self.permissions.len() {
            return Err(invalid("duplicate restricted destination permission"));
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
    "connection",
    "keep-alive",
    "upgrade",
    "te",
    "trailer",
    "transfer-encoding",
    "content-length",
];

fn validate_headers(names: &[String], credential: &str) -> io::Result<()> {
    if names.len() > 16 {
        return Err(invalid("too many broker pass-through headers"));
    }

    let unique: BTreeSet<_> = names.iter().collect();
    if unique.len() != names.len() {
        return Err(invalid("duplicate broker pass-through header"));
    }

    for name in names {
        if name.is_empty()
            || name.len() > 64
            || !name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            || name == credential
            || RESERVED_HEADERS.contains(&name.as_str())
            || ["proxy-", "x-forwarded-", "sec-"]
                .iter()
                .any(|prefix| name.starts_with(prefix))
        {
            return Err(invalid(
                "broker pass-through headers must be lowercase names that carry no credentials or routing",
            ));
        }
    }
    Ok(())
}

impl BrokerRoute {
    pub fn validate(&self) -> io::Result<()> {
        self.limits.validate()?;
        if self.secret.id.is_nil() || self.secret.revision.get() > i64::MAX as u64 {
            return Err(invalid("invalid broker secret reference"));
        }

        if !matches!(
            self.credential_header.as_str(),
            "authorization" | "x-api-key"
        ) || self.credential_prefix.len() > 64
            || !self
                .credential_prefix
                .bytes()
                .all(|b| (32..=126).contains(&b))
        {
            return Err(invalid("invalid broker credential mapping"));
        }

        validate_headers(&self.request_headers, &self.credential_header)?;
        validate_headers(&self.response_headers, &self.credential_header)?;
        if self.methods.is_empty()
            || self.methods.len() > 8
            || self.paths.is_empty()
            || self.paths.len() > 64
        {
            return Err(invalid("invalid broker method/path count"));
        }

        for method in &self.methods {
            if !matches!(
                method.as_str(),
                "GET" | "HEAD" | "POST" | "PUT" | "PATCH" | "DELETE" | "OPTIONS"
            ) {
                return Err(invalid("unsupported broker method"));
            }
        }

        for path in &self.paths {
            if !path.starts_with('/')
                || path.starts_with("//")
                || path.len() > 2048
                || !path
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"/-._~".contains(&b))
                || path.split('/').any(|part| matches!(part, "." | ".."))
            {
                return Err(invalid(
                    "broker paths must be exact unambiguous origin paths",
                ));
            }
        }

        for values in [&self.methods, &self.paths] {
            let unique: BTreeSet<_> = values.iter().collect();
            if unique.len() != values.len() {
                return Err(invalid("duplicate broker method or path"));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
