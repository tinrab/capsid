use std::{str::FromStr, time::Duration};

use capsid_core::units::{KIB, bytes_usize};
use serde::{Deserialize, Serialize};

use super::validate_host;
use crate::{
    PassId, ProjectId,
    access::Principal,
    error::{Error, Result},
    time::UnixMillis,
};

// Where an edge takes tickets, on the host of every route for people.
pub const ENTER_PATH: &str = "/.capsid/enter";

pub const TICKET_PARAMETER: &str = "ticket";

pub const TICKET_TTL: Duration = Duration::from_mins(1);

pub const PASS_TTL: Duration = Duration::from_hours(12);

const MAX_PATH_BYTES: usize = bytes_usize(4 * KIB);

// What someone wants to open, from the URL they have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Address {
    pub host: String,

    // With the query.
    pub path: String,
}

impl Address {
    pub fn without_query(&self) -> &str {
        self.path
            .split_once('?')
            .map_or(&self.path, |(path, _)| path)
    }
}

impl FromStr for Address {
    type Err = Error;

    fn from_str(url: &str) -> Result<Self> {
        let rest = url
            .strip_prefix("https://")
            .or_else(|| url.strip_prefix("http://"))
            .unwrap_or(url);
        let rest = rest.split_once('#').map_or(rest, |(rest, _)| rest);
        let (authority, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        let host = match authority.rsplit_once(':') {
            Some((host, port)) if port.bytes().all(|byte| byte.is_ascii_digit()) => host,
            _ => authority,
        }
        .to_ascii_lowercase();
        validate_host(&host)?;

        let path = if path.starts_with('/') {
            path.to_owned()
        } else {
            format!("/{path}")
        };
        // A browser is sent there, and reads `//` at the start, or a backslash
        // for either slash, as the name of another host.
        let plain = |byte: u8| byte.is_ascii_graphic() && byte != b'\\';
        if path.len() > MAX_PATH_BYTES || path.starts_with("//") || !path.bytes().all(plain) {
            return Err(Error::invalid(format!("{url} isn't the URL of a page")));
        }
        Ok(Self { host, path })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct OpenRoute {
    pub url: String,
}

// A link that lets in whoever follows it first.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Opened {
    pub url: String,

    pub expires_at: UnixMillis,
}

// What the leader gives an edge for a ticket.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Entered {
    // The signed claims, which the browser keeps.
    pub pass: String,

    pub expires_at: UnixMillis,

    // Where the browser goes next, on the same host.
    pub path: String,
}

// What a pass says: who may use the routes for people that a project has on one
// host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PassClaims {
    pub jti: PassId,

    // The host.
    pub aud: String,

    pub iat: u64,

    pub exp: u64,

    pub project: ProjectId,

    pub principal: Principal,
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_an_address_is_a_path_on_one_host() -> Result {
        let parsed = |url: &str| url.parse::<Address>().map(|at| (at.host, at.path));
        let found = |host: &str, path: &str| (host.to_owned(), path.to_owned());
        assert_eq!(
            parsed("https://Box.acme.example:8443/a/b?c=d#e")?,
            found("box.acme.example", "/a/b?c=d")
        );
        assert_eq!(parsed("http://box.localhost")?, found("box.localhost", "/"));
        assert_eq!(
            parsed("box.localhost?a=b")?,
            found("box.localhost", "/?a=b")
        );
        assert_eq!(
            "box.localhost/a?b=/c".parse::<Address>()?.without_query(),
            "/a"
        );
        for url in [
            "https://box.localhost//other.example",
            "https://box.localhost/\\other.example",
            "https://box.localhost/\t/other.example",
            "https://someone@box.localhost/",
            "ftp://box.localhost/",
            "/a",
            "",
        ] {
            assert!(url.parse::<Address>().is_err(), "{url}");
        }
        Ok(())
    }
}
