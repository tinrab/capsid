use std::{fmt, str::FromStr};

use rusqlite::{
    ToSql,
    types::{FromSql, FromSqlError, FromSqlResult, ToSqlOutput, ValueRef},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::Error;

const HEX_LENGTH: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PeerDigest(String);

impl PeerDigest {
    pub(crate) fn of(certificate: &[u8]) -> Self {
        Self(format!("{:x}", Sha256::digest(certificate)))
    }
}

impl fmt::Display for PeerDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl FromStr for PeerDigest {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        if value.len() != HEX_LENGTH
            || !value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(Error::invalid(
                "a peer certificate digest has 64 lowercase hexadecimal digits",
            ));
        }
        Ok(Self(value.to_owned()))
    }
}

impl TryFrom<String> for PeerDigest {
    type Error = Error;

    fn try_from(value: String) -> Result<Self, Error> {
        value.parse()
    }
}

impl From<PeerDigest> for String {
    fn from(value: PeerDigest) -> Self {
        value.0
    }
}

impl ToSql for PeerDigest {
    fn to_sql(&self) -> rusqlite::Result<ToSqlOutput<'_>> {
        Ok(ToSqlOutput::from(self.0.as_str()))
    }
}

impl FromSql for PeerDigest {
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| FromSqlError::Other(Box::new(error)))
    }
}
