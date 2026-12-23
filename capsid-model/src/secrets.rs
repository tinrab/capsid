use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    num::NonZeroU64,
    str::FromStr,
};

use capsid_protocol::{
    MAX_ENVIRONMENT, SecretId, is_environment_name,
    secrets::{Delivery, OnChange, SecretBinding},
};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    revision,
};

// Named secrets in the whole cluster.
pub(crate) const MAX_SECRETS: u64 = 16_384;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SecretReference {
    pub id: SecretId,

    pub revision: NonZeroU64,
}

impl fmt::Display for SecretReference {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}:{}", self.id, self.revision)
    }
}

impl FromStr for SecretReference {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (id, revision) = revision::parse(value, "secret")?;
        Ok(Self {
            id: SecretId::from_uuid(id),
            revision,
        })
    }
}

impl SecretReference {
    pub fn is_valid(&self) -> bool {
        revision::is_valid(self.id.as_uuid(), self.revision)
    }
}

pub type SecretBindings = BTreeMap<String, SecretBinding>;

// Secrets bound to environment variables, beside the `ordinary` ones.
pub fn validate_secret_bindings(
    bindings: &SecretBindings,
    ordinary: &BTreeMap<String, String>,
) -> Result<()> {
    if bindings.len().saturating_add(ordinary.len()) > MAX_ENVIRONMENT {
        return Err(Error::invalid(format!(
            "combined application environment exceeds {MAX_ENVIRONMENT} entries"
        )));
    }

    for name in bindings.keys() {
        if !is_environment_name(name) {
            return Err(Error::invalid("invalid secret environment name"));
        }

        if ordinary.contains_key(name) {
            return Err(Error::invalid(
                "secret and ordinary environment names overlap",
            ));
        }
    }
    Ok(())
}

pub(crate) fn validate_secrets(
    secrets: &Delivery,
    ordinary: &BTreeMap<String, String>,
) -> Result<()> {
    secrets.validate()?;
    validate_secret_bindings(&secrets.environment, ordinary)?;
    let mut names = BTreeSet::new();
    for binding in secrets.credentials.values() {
        for name in binding.environment.keys() {
            if !is_environment_name(name) {
                return Err(Error::invalid("invalid credential environment name"));
            }

            if ordinary.contains_key(name)
                || secrets.environment.contains_key(name)
                || !names.insert(name)
            {
                return Err(Error::invalid(format!(
                    "credential environment variable {name} is set twice"
                )));
            }
        }
    }

    if secrets.environment.len() + ordinary.len() + names.len() > MAX_ENVIRONMENT {
        return Err(Error::invalid(format!(
            "combined application environment exceeds {MAX_ENVIRONMENT} entries"
        )));
    }
    Ok(())
}

// Whether a new revision of a secret the attempt follows replaces it.
pub fn restarts_on_change(secrets: &Delivery) -> bool {
    secrets
        .bindings()
        .any(|binding| binding.follows() && binding.on_change == OnChange::Restart)
}
