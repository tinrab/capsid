use std::{fmt, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

// Where the guest agent writes an attempt's credentials.
pub const DIRECTORY: &str = "/run/capsid/identity";

pub const CERTIFICATE_FILE: &str = "certificate.pem";

pub const KEY_FILE: &str = "key.pem";

pub const BUNDLE_FILE: &str = "bundle.pem";

pub const TOKEN_EXTENSION: &str = "jwt";

const MAX_TOKEN_FILES: usize = 8;

const MAX_AUDIENCE_BYTES: usize = 256;

const MAX_NAME_BYTES: usize = 64;

// The guest API path that issues a token, under the guest API's prefix.
pub const TOKEN_PATH: &str = "/identity";

pub const CERTIFICATE_PATH: &str = "/identity/certificate";

// The credentials an attempt asks to have written for it, and renewed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tokens: Vec<TokenFile>,

    #[serde(default)]
    pub certificate: bool,
}

impl Delivery {
    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty() && !self.certificate
    }

    pub fn validate(&self) -> Result<()> {
        if self.tokens.len() > MAX_TOKEN_FILES {
            return Err(Error::invalid("an attempt takes at most 8 token files"));
        }

        for (index, file) in self.tokens.iter().enumerate() {
            file.validate()?;
            if self.tokens[..index]
                .iter()
                .any(|other| other.name == file.name)
            {
                return Err(Error::invalid("token file names must be unique"));
            }
        }
        Ok(())
    }
}

// A token for `audience`, written to `<name>.jwt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenFile {
    pub name: String,

    pub audience: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_seconds: Option<u32>,
}

impl TokenFile {
    pub fn validate(&self) -> Result<()> {
        let name = self.name.as_bytes();
        if name.is_empty()
            || name.len() > MAX_NAME_BYTES
            || !name
                .iter()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
            || name[0] == b'-'
        {
            return Err(Error::invalid(
                "a token file name is 1 to 64 lowercase letters, digits, and dashes",
            ));
        }
        validate_audience(&self.audience)
    }
}

impl FromStr for TokenFile {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, audience) = value
            .split_once('=')
            .ok_or_else(|| Error::invalid("a token file is NAME=AUDIENCE"))?;
        let file = Self {
            name: name.to_owned(),
            audience: audience.to_owned(),
            lifetime_seconds: None,
        };
        file.validate()?;
        Ok(file)
    }
}

fn validate_audience(audience: &str) -> Result<()> {
    if audience.is_empty()
        || audience.len() > MAX_AUDIENCE_BYTES
        || audience.chars().any(char::is_control)
    {
        return Err(Error::invalid(
            "an audience is 1 to 256 bytes without control characters",
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    pub audience: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_seconds: Option<u32>,
}

impl TokenRequest {
    pub fn validate(&self) -> Result<()> {
        validate_audience(&self.audience)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CertificateRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifetime_seconds: Option<u32>,
}

// A bearer credential, so its `Debug` leaves the token out.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Token {
    pub token: String,

    pub expires_at_ms: u64,
}

impl fmt::Debug for Token {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Token")
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}

// An X.509 credential: the certificate and its key, with the CA certificates
// that verify it; its `Debug` leaves the key out.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Certificate {
    pub spiffe_id: String,

    pub certificate: String,

    pub key: String,

    pub bundle: String,

    pub expires_at_ms: u64,
}

impl fmt::Debug for Certificate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Certificate")
            .field("spiffe_id", &self.spiffe_id)
            .field("expires_at_ms", &self.expires_at_ms)
            .finish_non_exhaustive()
    }
}
