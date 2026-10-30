//! Validated destinations and immutable restricted-network configuration.

use std::io;
use std::num::{NonZeroU16, NonZeroU64};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::domain::SecretReference;

#[cfg(test)]
mod tests;

pub(crate) fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

/// Validate a catalogue name before using it as a selector or URL component.
pub fn validate_name(name: &str) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 64
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(invalid(
            "network name must contain 1..64 ASCII letters, digits, hyphens or underscores",
        ));
    }
    Ok(())
}

/// Exact ASCII DNS name. IP literals, search names, and ambiguous spellings fail.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Hostname(String);

impl Hostname {
    /// Parse a fully qualified DNS name without a trailing dot; fold ASCII case.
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
            || value.parse::<std::net::IpAddr>().is_ok()
        {
            return Err(invalid("IP destinations are not hostname policies"));
        }
        Ok(Self(value.to_ascii_lowercase()))
    }

    /// Canonical DNS name for resolution, policy matching, and TLS identity.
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

/// Canonical destination shared by policy, request parsing, DNS, and TLS.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Destination {
    /// Exact hostname; wildcards and IP literals are unsupported.
    pub host: Hostname,
    /// Explicit nonzero destination port.
    pub port: NonZeroU16,
}

impl Destination {
    /// Parse an authority, requiring an explicit port when no default is given.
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

    /// Parse an absolute HTTP proxy target and require a matching Host field.
    /// CONNECT callers use `authority` without a default instead.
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

/// Immutable catalogue selection, independent of a reusable operator name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reference {
    /// Random catalogue identity, retained across revisions.
    pub id: Uuid,
    /// Monotonically increasing immutable revision.
    pub revision: NonZeroU64,
}

impl std::fmt::Display for Reference {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}:{}", self.id, self.revision)
    }
}

impl std::str::FromStr for Reference {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let (id, revision) = value
            .split_once(':')
            .ok_or_else(|| invalid("expected UUID:REVISION"))?;
        let id = Uuid::parse_str(id).map_err(|_| invalid("invalid network identity"))?;
        let revision: NonZeroU64 = revision
            .parse()
            .map_err(|_| invalid("invalid network revision"))?;
        if id.is_nil() || revision.get() > i64::MAX as u64 {
            return Err(invalid("invalid network reference"));
        }
        Ok(Self { id, revision })
    }
}

/// Idempotent catalogue publication with an optional current-revision precondition.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PutRequest {
    /// Identity reused after lost replies, together with the original input.
    pub request_id: crate::domain::RequestId,
    /// Operator name to create or update.
    pub name: String,
    /// Current revision required for an update; absent for creation.
    pub expected: Option<Reference>,
    /// Policy or broker-route configuration; no secret plaintext.
    pub definition: Definition,
}

/// Idempotent name removal. Existing pinned revisions remain resolvable.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Identity reused after a lost reply.
    pub request_id: crate::domain::RequestId,
    /// Exact current revision to remove.
    pub reference: Reference,
}

/// Operator-owned immutable network configuration. Names share one namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "spec",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Definition {
    /// Exact-destination HTTP/CONNECT policy.
    Policy(Policy),
    /// Fixed HTTPS upstream with managed credential injection.
    Broker(BrokerRoute),
}

impl Definition {
    /// Check configuration before accepting a catalogue mutation.
    pub fn validate(&self) -> io::Result<()> {
        match self {
            Self::Policy(policy) => policy.validate(),
            Self::Broker(route) => route.validate(),
        }
    }
}

/// Accepted catalogue revision, safe to inspect without resolving secret values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    /// Operator name when this revision was published; it may later be reused.
    pub name: String,
    /// Immutable identity used by workload selections and mutation preconditions.
    pub reference: Reference,
    /// Validated policy or broker configuration.
    pub definition: Definition,
}

/// Proxy operation authorized for an exact destination.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    /// Plain HTTP requests with a separately checked target on every request.
    Http,
    /// Opaque HTTPS tunnel; this grants no inspection of paths or content.
    Connect,
}

/// One permitted destination and operation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Permission {
    /// Exact network destination.
    pub destination: Destination,
    /// Permitted proxy operation.
    pub operation: Operation,
}

/// Finite attempt allowances. Renewal retains the same spent counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// Maximum simultaneously admitted requests and tunnels.
    pub concurrent: u16,
    /// Cumulative request/tunnel admissions, including failed dispatches.
    pub requests: u64,
    /// Cumulative bytes in both directions, including HTTP bodies.
    pub bytes: u64,
    /// Maximum grant lifetime without renewed authority.
    pub lifetime_seconds: u32,
    /// Maximum idle time for an admitted operation.
    pub idle_seconds: u32,
}

impl Limits {
    /// Reject unusable and excessively large resource configurations.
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

/// Restricted proxy configuration. An empty permission list denies all targets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    /// At most 128 unique destination/operation pairs.
    pub permissions: Vec<Permission>,
    /// At most eight guest route names mapped to immutable broker revisions.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub brokers: std::collections::BTreeMap<String, Reference>,
    /// Attempt-scoped resource allowances.
    pub limits: Limits,
}

impl Policy {
    /// Validate before publication or resource allocation.
    pub fn validate(&self) -> io::Result<()> {
        self.limits.validate()?;
        if self.brokers.len() > 8 {
            return Err(invalid("too many broker routes in restricted policy"));
        }
        let mut references = std::collections::BTreeSet::new();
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
        let unique: std::collections::BTreeSet<_> = self.permissions.iter().collect();
        if unique.len() != self.permissions.len() {
            return Err(invalid("duplicate restricted destination permission"));
        }
        Ok(())
    }

    /// Match an already canonicalized destination without wildcard expansion.
    pub fn permits(&self, destination: &Destination, operation: Operation) -> bool {
        self.permissions
            .iter()
            .any(|p| p.destination == *destination && p.operation == operation)
    }
}

/// Fixed-upstream broker route; contains a secret reference, never its value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerRoute {
    /// HTTPS destination; scheme cannot be overridden by the guest.
    pub upstream: Destination,
    /// Exact HTTP methods; CONNECT and upgrades are unsupported.
    pub methods: Vec<String>,
    /// Exact origin-form paths, excluding queries and encoded path aliases.
    pub paths: Vec<String>,
    /// Pinned managed-secret value revision.
    pub secret: SecretReference,
    /// Credential field. Only Authorization and X-API-Key are initially supported.
    pub credential_header: String,
    /// Public prefix prepended to the secret, for example `Bearer `.
    pub credential_prefix: String,
    /// Further caller request headers passed upstream, such as an API version.
    /// They can never carry credentials, cookies, or routing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub request_headers: Vec<String>,
    /// Further upstream response headers returned to the guest, such as a
    /// request ID or rate-limit state. They can never set cookies or challenges.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub response_headers: Vec<String>,
    /// Attempt-scoped resource allowances.
    pub limits: Limits,
}

/// Headers a route can never pass in either direction: credentials, cookies,
/// routing and proxy fields, and HTTP framing that the gateway owns.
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

/// Check one route's pass-through header list.
fn validate_headers(names: &[String], credential: &str) -> io::Result<()> {
    if names.len() > 16 {
        return Err(invalid("too many broker pass-through headers"));
    }
    let unique: std::collections::BTreeSet<_> = names.iter().collect();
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
    /// Validate route syntax without resolving or disclosing its credential.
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
            let unique: std::collections::BTreeSet<_> = values.iter().collect();
            if unique.len() != values.len() {
                return Err(invalid("duplicate broker method or path"));
            }
        }
        Ok(())
    }
}
