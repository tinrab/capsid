use std::{fmt, str::FromStr};

use capsid_core::sql_text;

use crate::{Result, StoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorityEpoch(uuid::Uuid);

impl AuthorityEpoch {
    pub fn generate() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    pub fn uuid(&self) -> uuid::Uuid {
        self.0
    }
}

impl fmt::Display for AuthorityEpoch {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl FromStr for AuthorityEpoch {
    type Err = StoreError;

    fn from_str(value: &str) -> Result<Self> {
        uuid::Uuid::parse_str(value).map(Self).map_err(|error| {
            StoreError::corrupt("invalid controller authority epoch").with_source(error)
        })
    }
}

sql_text!(AuthorityEpoch);
