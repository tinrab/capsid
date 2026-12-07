use std::str::FromStr;

use capsid_protocol::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    ProjectId,
    error::{Error, Result},
    time::UnixMillis,
};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum SealKind {
        File = "file",
        Shamir = "shamir",
    }
}

impl FromStr for SealKind {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        Self::from_name(value).ok_or_else(|| Error::invalid("seal kind must be file or shamir"))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for SealKind {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.as_str()))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for SealKind {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Seal {
    pub kind: SealKind,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub threshold: Option<u8>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shares: Option<u8>,

    pub created_at: UnixMillis,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Term {
    pub number: u64,

    pub project_keys: u64,

    pub created_at: UnixMillis,
}

// The answering controller's view of the cluster's keyring.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub sealed: bool,

    // Shamir shares this controller holds toward unsealing.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub shares_held: u8,

    pub seals: Vec<Seal>,

    pub terms: Vec<Term>,

    // Secret revisions still sealed under an older project key.
    pub values_to_rewrap: u64,
}

fn is_zero(value: &u8) -> bool {
    *value == 0
}

// A seal to add: this controller's seal file, or a new split of the root key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SealRequest {
    File,
    Shamir { shares: u8, threshold: u8 },
}

// A seal just added, with the shares of a Shamir seal, which are shown once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Added {
    pub kind: SealKind,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnsealRequest {
    pub share: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectKey {
    pub project: ProjectId,

    pub generation: u64,
}
