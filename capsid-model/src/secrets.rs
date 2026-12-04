use std::{collections::BTreeMap, fmt, num::NonZeroU64, str::FromStr};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::{Error, Result};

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
        let (id, revision) = value
            .split_once(':')
            .ok_or_else(|| Error::invalid("expected UUID:REVISION"))?;
        let id =
            Uuid::parse_str(id).map_err(|_| Error::invalid("invalid secret reference identity"))?;
        let revision = revision
            .parse::<NonZeroU64>()
            .map_err(|_| Error::invalid("invalid secret reference revision"))?;
        if id.is_nil() || revision.get() > i64::MAX as u64 {
            return Err(Error::invalid("invalid secret reference"));
        }
        Ok(Self { id, revision })
    }
}

pub type SecretBindings = BTreeMap<String, SecretReference>;

pub fn validate_secret_bindings(
    bindings: &SecretBindings,
    ordinary: &BTreeMap<String, String>,
) -> Result<()> {
    if bindings.len().saturating_add(ordinary.len()) > 128 {
        return Err(Error::invalid(
            "combined application environment exceeds 128 entries",
        ));
    }

    for (name, reference) in bindings {
        if name.is_empty() || name.len() > 128 || name.contains(['=', '\0']) {
            return Err(Error::invalid("invalid secret environment name"));
        }

        if ordinary.contains_key(name) {
            return Err(Error::invalid(
                "secret and ordinary environment names overlap",
            ));
        }
        if reference.id.is_nil() || reference.revision.get() > i64::MAX as u64 {
            return Err(Error::invalid("invalid secret environment reference"));
        }
    }
    Ok(())
}
