use std::{fmt, str::FromStr};

use crate::error::{Error, Result};

const MAX_HEADER_BYTES: usize = 64;

const MAX_USER_BYTES: usize = 128;

const BEARER: &str = "bearer";

const BASIC: &str = "basic";

// GitHub and GitLab take a token as the password of any user, and GitHub
// documents this one.
const TOKEN_USER: &str = "x-access-token";

// Headers that frame or route a message, or that belong to one connection.
const RESERVED: [&str; 16] = [
    "authorization",
    "connection",
    "content-encoding",
    "content-length",
    "content-type",
    "cookie",
    "expect",
    "host",
    "keep-alive",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "via",
];

// How a request carries a credential: `bearer`, `basic` or `basic/USER`, or the
// name of a header that has the bare value.
#[derive(Debug, Clone, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum CredentialForm {
    #[default]
    Bearer,

    Basic {
        user: Option<String>,
    },

    Header(String),
}

capsid_core::text_serde!(CredentialForm);

impl CredentialForm {
    pub fn basic_user(user: Option<&str>) -> &str {
        user.unwrap_or(TOKEN_USER)
    }

    pub fn header(&self) -> &str {
        match self {
            Self::Bearer | Self::Basic { .. } => "authorization",
            Self::Header(name) => name,
        }
    }
}

impl fmt::Display for CredentialForm {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bearer => formatter.write_str(BEARER),
            Self::Basic { user: None } => formatter.write_str(BASIC),
            Self::Basic { user: Some(user) } => write!(formatter, "{BASIC}/{user}"),
            Self::Header(name) => formatter.write_str(name),
        }
    }
}

impl FromStr for CredentialForm {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if value == BEARER {
            return Ok(Self::Bearer);
        }

        if value == BASIC {
            return Ok(Self::Basic { user: None });
        }

        if let Some(user) = value
            .strip_prefix(BASIC)
            .and_then(|rest| rest.strip_prefix('/'))
        {
            if user.is_empty()
                || user.len() > MAX_USER_BYTES
                || !user
                    .bytes()
                    .all(|byte| byte.is_ascii_graphic() && byte != b':')
            {
                return Err(Error::invalid(
                    "the user of a basic login is visible ASCII without a colon",
                ));
            }
            return Ok(Self::Basic {
                user: Some(user.to_owned()),
            });
        }

        let name = value.to_ascii_lowercase();
        if name.is_empty()
            || name.len() > MAX_HEADER_BYTES
            || !name.starts_with(|first: char| first.is_ascii_lowercase())
            || !name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
            || RESERVED.contains(&name.as_str())
        {
            return Err(Error::invalid(format!(
                "a credential goes as `{BEARER}`, `{BASIC}`, `{BASIC}/USER`, or in a header of its own, not in {value:?}"
            )));
        }
        Ok(Self::Header(name))
    }
}
