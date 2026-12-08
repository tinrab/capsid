use std::{collections::BTreeMap, fmt};

use serde::{Deserialize, Serialize};
use zeroize::Zeroize;

use crate::{
    error::{Error, Result},
    secrets::validate_file_name,
};

// Where the guest agent writes each credential's parts, in a directory named
// for its binding.
pub const DIRECTORY: &str = "/run/capsid/credentials";

// The guest API path that returns the attempt's issued credentials.
pub const PATH: &str = "/credentials";

pub const MAX_CREDENTIALS: usize = 4;

const MAX_ISSUER_NAME_BYTES: usize = 128;

// What an issuer hands an attempt, each written to a file of this name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Part {
    Username,

    Password,

    // A connection URL with the username and password in it.
    Url,
}

impl Part {
    pub const ALL: [Self; 3] = [Self::Username, Self::Password, Self::Url];

    pub fn file_name(self) -> &'static str {
        match self {
            Self::Username => "username",
            Self::Password => "password",
            Self::Url => "url",
        }
    }
}

// A credential an issuer of the instance's project creates for each attempt,
// with the environment variables that take its parts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialBinding {
    pub issuer: String,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, Part>,
}

pub(crate) fn validate(credentials: &BTreeMap<String, CredentialBinding>) -> Result<()> {
    if credentials.len() > MAX_CREDENTIALS {
        return Err(Error::Invalid("an attempt takes at most 4 credentials"));
    }

    for (name, binding) in credentials {
        validate_file_name(name)?;
        let issuer = &binding.issuer;
        if issuer.is_empty()
            || issuer.len() > MAX_ISSUER_NAME_BYTES
            || issuer.contains(|c: char| c.is_whitespace() || c.is_control() || c == '/')
        {
            return Err(Error::Invalid(
                "a credential names an issuer of the project",
            ));
        }
    }
    Ok(())
}

// Asks for the attempt's credentials; with `wait_ms`, the host holds the
// call until they are issued.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialsRequest {
    #[serde(default)]
    pub wait_ms: u64,
}

// Every credential of the attempt, or none and why while one is still being
// issued.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialValues {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub values: BTreeMap<String, CredentialValue>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialValue {
    pub username: String,

    pub password: String,

    pub url: String,

    pub valid_until_ms: u64,
}

impl CredentialValue {
    pub fn part(&self, part: Part) -> &str {
        match part {
            Part::Username => &self.username,
            Part::Password => &self.password,
            Part::Url => &self.url,
        }
    }
}

// A credential, so its `Debug` leaves the password and URL out.
impl fmt::Debug for CredentialValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CredentialValue")
            .field("username", &self.username)
            .field("valid_until_ms", &self.valid_until_ms)
            .finish_non_exhaustive()
    }
}

impl Drop for CredentialValue {
    fn drop(&mut self) {
        self.password.zeroize();
        self.url.zeroize();
    }
}
