use std::num::NonZeroU16;

use capsid_core::is_default;
use capsid_model::{
    SecretName,
    egress::{CredentialForm, HTTPS_PORT, SecretHost, host::Hostname},
};
use hyper::header::HeaderMap;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};

use crate::{
    access::Destination,
    error::{Error, Result},
};

const MAX_METHODS: usize = 16;

const MAX_METHOD_BYTES: usize = 32;

const MAX_PATHS: usize = 64;

const MAX_PATH_BYTES: usize = 2048;

// Headers that ask a server for another method or path than the request's own.
const OVERRIDES: [&str; 5] = [
    "x-original-url",
    "x-rewrite-url",
    "x-http-method",
    "x-http-method-override",
    "x-method-override",
];

#[derive(Debug, Clone, Copy)]
pub(crate) struct Request<'a> {
    pub(crate) method: &'a str,

    pub(crate) path: &'a str,
}

// A secret that the gateway adds to requests at one host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretRule {
    pub secret: SecretName,

    pub host: Hostname,

    #[serde(default = "https", skip_serializing_if = "is_https")]
    pub port: NonZeroU16,

    #[serde(default, skip_serializing_if = "is_default")]
    pub form: CredentialForm,

    // Every method if there is none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub methods: Vec<String>,

    // Every path if there is none. `/*` at the end of one covers every path
    // below it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
}

fn https() -> NonZeroU16 {
    HTTPS_PORT
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serde passes the field by reference"
)]
fn is_https(port: &NonZeroU16) -> bool {
    *port == HTTPS_PORT
}

pub(crate) fn overrides_target(headers: &HeaderMap) -> bool {
    OVERRIDES.iter().any(|name| headers.contains_key(*name))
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
            "a rule's paths are written in full from `/`, with `/*` only at the end",
        ));
    }
    Ok(())
}

impl From<&SecretHost> for SecretRule {
    fn from(at: &SecretHost) -> Self {
        Self {
            secret: at.secret.clone(),
            host: at.host.clone(),
            port: at.port,
            form: at.form.clone(),
            methods: Vec::new(),
            paths: Vec::new(),
        }
    }
}

impl SecretRule {
    pub(crate) fn is_at(&self, destination: &Destination) -> bool {
        self.host == destination.host && self.port == destination.port
    }

    // Whether it covers some requests at its host, and not others.
    pub(crate) fn is_partial(&self) -> bool {
        !self.methods.is_empty() || !self.paths.is_empty()
    }

    pub(crate) fn covers(&self, request: Request<'_>) -> bool {
        (self.methods.is_empty() || self.methods.iter().any(|method| method == request.method))
            && (self.paths.is_empty()
                || self
                    .paths
                    .iter()
                    .any(|pattern| covers(pattern, request.path)))
    }

    // A rule for paths goes before one for methods, and the longer path first.
    pub(crate) fn specificity(&self) -> (usize, bool) {
        let path = self.paths.iter().map(String::len).max().unwrap_or(0);
        (path, !self.methods.is_empty())
    }

    // Whether it gives everything that `other` does.
    pub(crate) fn includes(&self, other: &Self) -> bool {
        let narrows = |own: &[String], other: &[String]| {
            own.is_empty() || !other.is_empty() && other.iter().all(|entry| own.contains(entry))
        };
        self.secret == other.secret
            && self.host == other.host
            && self.port == other.port
            && self.form == other.form
            && narrows(&self.methods, &other.methods)
            && narrows(&self.paths, &other.paths)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.methods.len() > MAX_METHODS || self.paths.len() > MAX_PATHS {
            return Err(Error::invalid(format!(
                "a rule names at most {MAX_METHODS} methods and {MAX_PATHS} paths"
            )));
        }

        if !self.methods.iter().all(|method| {
            !method.is_empty()
                && method.len() <= MAX_METHOD_BYTES
                && method.bytes().all(|byte| byte.is_ascii_uppercase())
        }) {
            return Err(Error::invalid(
                "a rule's methods are written in capitals, such as `GET`",
            ));
        }

        for path in &self.paths {
            validate_path(path)?;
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
