use std::{fmt, str::FromStr};

use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::error::Error;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PeerDigest(ContentDigest);

impl PeerDigest {
    pub fn of(certificate: &[u8]) -> Self {
        Self(ContentDigest::of(certificate))
    }
}

impl fmt::Display for PeerDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.0.hex())
    }
}

impl FromStr for PeerDigest {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        ContentDigest::from_hex(value)
            .map(Self)
            .map_err(Error::Digest)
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
        value.0.hex().to_owned()
    }
}

#[cfg(feature = "sql")]
impl rusqlite::ToSql for PeerDigest {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(rusqlite::types::ToSqlOutput::from(self.0.hex()))
    }
}

#[cfg(feature = "sql")]
impl rusqlite::types::FromSql for PeerDigest {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        value
            .as_str()?
            .parse()
            .map_err(|error| rusqlite::types::FromSqlError::Other(Box::new(error)))
    }
}
