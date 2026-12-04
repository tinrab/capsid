use std::{collections::BTreeMap, fmt, num::NonZeroU64, str::FromStr};

use capsid_protocol::{MAX_ENVIRONMENT, MAX_ENVIRONMENT_NAME_BYTES};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::{Error, Result},
    revision,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretReference {
    pub id: Uuid,

    pub revision: NonZeroU64,
}

impl fmt::Display for SecretReference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.id, self.revision)
    }
}

impl FromStr for SecretReference {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (id, revision) = revision::parse(value, "secret")?;
        Ok(Self { id, revision })
    }
}

impl SecretReference {
    pub fn is_valid(&self) -> bool {
        revision::is_valid(self.id, self.revision)
    }
}

pub type SecretBindings = BTreeMap<String, SecretReference>;

pub fn validate_secret_bindings(
    bindings: &SecretBindings,
    ordinary: &BTreeMap<String, String>,
) -> Result<()> {
    if bindings.len().saturating_add(ordinary.len()) > MAX_ENVIRONMENT {
        return Err(Error::invalid(format!(
            "combined application environment exceeds {MAX_ENVIRONMENT} entries"
        )));
    }

    for (name, reference) in bindings {
        if name.is_empty() || name.len() > MAX_ENVIRONMENT_NAME_BYTES || name.contains(['=', '\0'])
        {
            return Err(Error::invalid("invalid secret environment name"));
        }

        if ordinary.contains_key(name) {
            return Err(Error::invalid(
                "secret and ordinary environment names overlap",
            ));
        }
        if !reference.is_valid() {
            return Err(Error::invalid("invalid secret environment reference"));
        }
    }
    Ok(())
}
