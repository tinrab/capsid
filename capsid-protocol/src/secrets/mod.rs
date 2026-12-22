pub mod credentials;

use std::{
    collections::BTreeMap,
    fmt,
    num::NonZeroU64,
    str::{self, FromStr},
};

use capsid_core::units::{KIB, bytes_usize};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use zeroize::Zeroize;

pub use self::credentials::{
    CredentialBinding, CredentialValue, CredentialValues, CredentialsRequest, Part,
};
use crate::{
    MAX_ENVIRONMENT_VALUE_BYTES, SecretName, Signal,
    error::{Error, Result},
    name::FILE_NAME,
};

// Where the guest agent writes an attempt's secret files.
pub const DIRECTORY: &str = "/run/capsid/secrets";

// The guest API path that returns the attempt's bound secrets, under the
// guest API's prefix.
pub const PATH: &str = "/secrets";

pub const MAX_SECRET_BYTES: usize = bytes_usize(64 * KIB);

pub(crate) const MAX_FILES: usize = 16;

// What happens to a running attempt when a secret it follows gets a new
// revision.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnChange {
    // Files are rewritten; environment keeps its value until the next attempt.
    #[default]
    Nothing,

    // The controller replaces the attempt.
    Restart,

    // The guest agent signals the main process after rewriting the files.
    Signal(Signal),
}

impl fmt::Display for OnChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Nothing => formatter.write_str("none"),
            Self::Restart => formatter.write_str("restart"),
            Self::Signal(signal) => signal.fmt(formatter),
        }
    }
}

impl FromStr for OnChange {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        match value {
            "none" => Ok(Self::Nothing),
            "restart" => Ok(Self::Restart),
            signal => signal.parse().map(Self::Signal).map_err(|error| {
                Error::invalid("a secret's change reaction is none, restart, or a signal")
                    .with_source(error)
            }),
        }
    }
}

// A secret of the instance's project, by name: `NAME` follows its newest
// revision and `NAME@3` keeps revision 3; `:restart` or `:SIGHUP` after it
// says what a new revision does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretBinding {
    pub secret: SecretName,

    pub revision: Option<NonZeroU64>,

    pub on_change: OnChange,
}

capsid_core::text_serde!(SecretBinding);

impl SecretBinding {
    // The secret and revision whose value the binding takes; bindings that
    // differ only in their reaction share it.
    pub fn selector(&self) -> String {
        match self.revision {
            Some(revision) => format!("{}@{revision}", self.secret),
            None => self.secret.to_string(),
        }
    }

    pub fn follows(&self) -> bool {
        self.revision.is_none()
    }
}

impl fmt::Display for SecretBinding {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.selector())?;
        if self.on_change != OnChange::Nothing {
            write!(formatter, ":{}", self.on_change)?;
        }
        Ok(())
    }
}

impl FromStr for SecretBinding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (selector, on_change) = match value.split_once(':') {
            Some((selector, on_change)) => (selector, on_change.parse()?),
            None => (value, OnChange::Nothing),
        };
        let (secret, revision) = match selector.split_once('@') {
            Some((secret, revision)) => (
                secret,
                Some(revision.parse().map_err(|error| {
                    Error::invalid("a secret binding's revision is a positive number")
                        .with_source(error)
                })?),
            ),
            None => (selector, None),
        };
        Ok(Self {
            secret: secret.parse()?,
            revision,
            on_change,
        })
    }
}

// The secrets an attempt asks the guest agent to deliver: environment
// variables set before the process starts, and files under `DIRECTORY`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "SecretsDelivery"))]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, SecretBinding>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<String, SecretBinding>,

    // Credentials issued for the attempt, by a name of the spec's own.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub credentials: BTreeMap<String, CredentialBinding>,
}

impl Delivery {
    pub fn is_empty(&self) -> bool {
        self.environment.is_empty() && self.files.is_empty() && self.credentials.is_empty()
    }

    pub fn bindings(&self) -> impl Iterator<Item = &SecretBinding> {
        self.environment.values().chain(self.files.values())
    }

    pub fn validate(&self) -> Result<()> {
        if self
            .environment
            .values()
            .any(|binding| matches!(binding.on_change, OnChange::Signal(_)))
        {
            return Err(Error::invalid(
                "a running process keeps its environment, so a secret environment variable takes none or restart",
            ));
        }

        if self.files.len() > MAX_FILES {
            return Err(Error::invalid(format!(
                "an attempt takes at most {MAX_FILES} secret files"
            )));
        }

        for name in self.files.keys() {
            FILE_NAME.validate(name)?;
        }
        credentials::validate(&self.credentials)
    }
}

// Checks a value bound to an environment variable.
pub fn validate_environment_value(value: &[u8]) -> Result<()> {
    if value.len() > MAX_ENVIRONMENT_VALUE_BYTES
        || value.contains(&0)
        || str::from_utf8(value).is_err()
    {
        return Err(Error::invalid(format!(
            "a secret in the environment must be UTF-8 without NUL, at most {MAX_ENVIRONMENT_VALUE_BYTES} bytes"
        )));
    }
    Ok(())
}

// A revision of one secret. A selector can come to name another secret, such as
// the project's own in place of one shared from above, at the same revision.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HeldSecret {
    pub id: Uuid,

    pub revision: NonZeroU64,
}

// Asks for the attempt's bound secrets that differ from those in `known`,
// keyed by selector; with `wait_ms`, the host holds the call until one does.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretsRequest {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub known: BTreeMap<String, HeldSecret>,

    #[serde(default)]
    pub wait_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretValues {
    pub values: BTreeMap<String, SecretValue>,
}

#[derive(Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretValue {
    pub held: HeldSecret,

    #[serde(with = "capsid_core::encoding")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub value: Vec<u8>,
}

// A secret, so its `Debug` leaves the value out.
impl fmt::Debug for SecretValue {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SecretValue")
            .field("held", &self.held)
            .finish_non_exhaustive()
    }
}

impl Drop for SecretValue {
    fn drop(&mut self) {
        self.value.zeroize();
    }
}

#[cfg(test)]
mod tests;
