use std::str;

use capsid_host::net::hop;
use capsid_model::{
    SecretReference,
    egress::{BrokeredHost, CredentialHeader},
};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};

use crate::{
    access::{Destination, Limits, has_duplicates},
    error::{Error, Result},
};

const MAX_PASS_THROUGH_HEADERS: usize = 16;

const MAX_HEADER_NAME_BYTES: usize = 64;

const MAX_CREDENTIAL_PREFIX_BYTES: usize = 64;

const MAX_PATHS: usize = 64;

const MAX_PATH_BYTES: usize = 2048;

const METHODS: [&str; 7] = ["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"];

const EVERY_PATH: &str = "/*";

const EVERY_HEADER: &str = "*";

// Headers that carry credentials or routing, or that ask for another method
// or path than the one the route checked.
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
    "x-http-method",
    "x-http-method-override",
    "x-method-override",
    "trailer",
    "content-length",
];

const RESERVED_PREFIXES: [&str; 3] = ["proxy-", "x-forwarded-", "sec-"];

// One API, with the credential that the gateway adds to requests to it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerRoute {
    pub upstream: Destination,

    #[serde(default = "every_method")]
    pub methods: Vec<String>,

    // `/*` at the end of one covers every path below it.
    #[serde(default = "every_path")]
    pub paths: Vec<String>,

    pub secret: SecretReference,

    #[serde(default)]
    pub credential_header: CredentialHeader,

    // Text before the credential, or the header's usual one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_prefix: Option<String>,

    // Lowercase names, or `*` alone for every header that isn't reserved.
    #[serde(default = "every_header")]
    pub request_headers: Vec<String>,

    #[serde(default = "every_header")]
    pub response_headers: Vec<String>,

    #[serde(default)]
    pub limits: Limits,
}

fn every_method() -> Vec<String> {
    METHODS.map(str::to_owned).to_vec()
}

fn every_path() -> Vec<String> {
    vec![EVERY_PATH.to_owned()]
}

fn every_header() -> Vec<String> {
    vec![EVERY_HEADER.to_owned()]
}

fn is_reserved(header: &str) -> bool {
    RESERVED_HEADERS.contains(&header)
        || hop::is_hop_by_hop(header)
        || RESERVED_PREFIXES
            .iter()
            .any(|prefix| header.starts_with(prefix))
}

fn passes(names: &[String], header: &str) -> bool {
    !is_reserved(header)
        && names
            .iter()
            .any(|name| name == EVERY_HEADER || name == header)
}

fn validate_headers(names: &[String]) -> Result<()> {
    if names == [EVERY_HEADER] {
        return Ok(());
    }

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
            || is_reserved(name)
        {
            return Err(Error::invalid(
                "broker pass-through headers must be `*` alone, or lowercase names that carry no credentials or routing",
            ));
        }
    }
    Ok(())
}

fn validate_path(path: &str) -> Result<()> {
    let fixed = path.strip_suffix('*').unwrap_or(path);
    if !path.starts_with('/')
        || path.starts_with("//")
        || path.len() > MAX_PATH_BYTES
        || (fixed != path && !fixed.ends_with('/'))
        || !fixed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"/-._~".contains(&b))
        || path.split('/').any(|part| matches!(part, "." | ".."))
    {
        return Err(Error::invalid(
            "broker paths must be unambiguous origin paths, with `/*` only at the end",
        ));
    }
    Ok(())
}

// Whole segments only: `/v1/*` covers `/v1/models`, but not `/v1` or `/v10`.
fn covers(pattern: &str, path: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(parent) => path.starts_with(parent) && is_unambiguous(path),
        None => path == pattern,
    }
}

// Whether every server reads the path as it is written. One may resolve empty
// and dotted segments, encoded slashes, and parameters after `;` into a path
// that the pattern doesn't cover.
fn is_unambiguous(path: &str) -> bool {
    let mut segments = path.split('/').skip(1).peekable();
    while let Some(segment) = segments.next() {
        if segment.is_empty() && segments.peek().is_some() {
            return false;
        }

        let decoded: Vec<u8> = percent_decode_str(segment).collect();
        let name = decoded.split(|b| *b == b';').next().unwrap_or_default();
        if matches!(name, b"." | b"..")
            || decoded
                .iter()
                .any(|b| matches!(b, b'/' | b'\\') || b.is_ascii_control())
        {
            return false;
        }
    }
    true
}

impl BrokerRoute {
    // Everything on the host that the credential allows.
    pub fn to(broker: &BrokeredHost, secret: SecretReference) -> Self {
        Self {
            upstream: Destination {
                host: broker.host.clone(),
                port: broker.port,
            },
            methods: every_method(),
            paths: every_path(),
            secret,
            credential_header: broker.header,
            credential_prefix: None,
            request_headers: every_header(),
            response_headers: every_header(),
            limits: Limits::default(),
        }
    }

    pub fn allows(&self, method: &str, path: &str) -> bool {
        self.methods.iter().any(|allowed| allowed == method)
            && self.paths.iter().any(|pattern| covers(pattern, path))
    }

    pub(crate) fn sends(&self, header: &str) -> bool {
        passes(&self.request_headers, header)
    }

    pub(crate) fn returns(&self, header: &str) -> bool {
        passes(&self.response_headers, header)
    }

    pub(crate) fn prefix(&self) -> &str {
        self.credential_prefix
            .as_deref()
            .unwrap_or_else(|| self.credential_header.usual_prefix())
    }

    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        if !self.secret.is_valid() {
            return Err(Error::invalid("invalid broker secret reference"));
        }

        let prefix = self.prefix();
        if prefix.len() > MAX_CREDENTIAL_PREFIX_BYTES
            || !prefix.bytes().all(|b| (32..=126).contains(&b))
        {
            return Err(Error::invalid("invalid broker credential mapping"));
        }

        validate_headers(&self.request_headers)?;
        validate_headers(&self.response_headers)?;
        if self.methods.is_empty() || self.paths.is_empty() || self.paths.len() > MAX_PATHS {
            return Err(Error::invalid("invalid broker method/path count"));
        }

        if !self
            .methods
            .iter()
            .all(|method| METHODS.contains(&method.as_str()))
        {
            return Err(Error::invalid("unsupported broker method"));
        }

        for path in &self.paths {
            validate_path(path)?;
        }

        if has_duplicates(&self.methods) || has_duplicates(&self.paths) {
            return Err(Error::invalid("duplicate broker method or path"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_a_pattern_covers_whole_segments_that_no_server_resolves_away() {
        for (pattern, path, covered) in [
            ("/v1/messages", "/v1/messages", true),
            ("/v1/messages", "/v1/messages/1", false),
            ("/v1/*", "/v1/messages/1", true),
            ("/v1/*", "/v1/a%20b", true),
            ("/v1/*", "/v1/", true),
            ("/v1/*", "/v1", false),
            ("/v1/*", "/v10", false),
            ("/v1/*", "/v1/../admin", false),
            ("/v1/*", "/v1/%2e%2E/admin", false),
            ("/v1/*", "/v1/..%2fadmin", false),
            ("/v1/*", "/v1/..;a/admin", false),
            ("/v1/*", "/v1/..%5cadmin", false),
            ("/v1/*", "/v1//admin", false),
            ("/*", "/", true),
            ("/*", "//other.example.com/", false),
        ] {
            assert_eq!(covers(pattern, path), covered, "{pattern} {path}");
        }

        for pattern in ["/v1*", "/v1/*/x", "*", "/../*"] {
            assert!(validate_path(pattern).is_err(), "{pattern}");
        }
    }
}
