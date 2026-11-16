use std::{collections::BTreeSet, str::FromStr};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{LedgerId, NAME},
    error::{Error, Result},
};

pub const MAX_BINDINGS: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Access {
    Read,

    Append,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binding {
    pub name: String,

    pub access: Access,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ledger: Option<LedgerId>,
}

impl FromStr for Binding {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        let (name, access) = match value.split_once(':') {
            None => (value, Access::Append),
            Some((name, "read")) => (name, Access::Read),
            Some((name, "append")) => (name, Access::Append),
            Some(_) => return Err(Error::invalid("ledger access must be read or append")),
        };
        NAME.validate(name)?;
        Ok(Self {
            name: name.into(),
            access,
            ledger: None,
        })
    }
}

impl Binding {
    pub fn validate_all(bindings: &[Self]) -> Result<()> {
        if bindings.len() > MAX_BINDINGS {
            return Err(Error::invalid("at most 16 ledgers may be bound"));
        }

        let mut seen = BTreeSet::new();
        for binding in bindings {
            NAME.validate(&binding.name)?;
            if !seen.insert(binding.name.as_str()) {
                return Err(Error::invalid("duplicate ledger binding"));
            }
        }
        Ok(())
    }
}
