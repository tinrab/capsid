use capsid_core::string_newtype;
use capsid_protocol::ContentDigest;

use crate::error::Error;

// The bare hex of a certificate's SHA-256, as JSON, columns, and logs carry it.
string_newtype! {
    #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub struct PeerDigest(String);
    error = Error;
}

#[cfg(feature = "sql")]
capsid_core::sql_text!(PeerDigest);

impl PeerDigest {
    pub fn of(certificate: &[u8]) -> Self {
        Self(ContentDigest::of(certificate).hex().to_owned())
    }

    pub fn create(value: impl Into<String>) -> Result<Self, Error> {
        let value = value.into();
        ContentDigest::from_hex(&value).map_err(Error::Digest)?;
        Ok(Self(value))
    }
}
