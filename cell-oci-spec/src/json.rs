//! Shared JSON boundaries. Callers retain their own byte limits and file I/O.
use crate::{Error, Validate};
use serde::{Serialize, de::DeserializeOwned};

/// Decode one complete JSON document and apply intrinsic semantic validation.
pub fn from_slice<T: DeserializeOwned + Validate>(bytes: &[u8]) -> Result<T, Error> {
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    let value: T =
        serde_path_to_error::deserialize(&mut decoder).map_err(|error| Error::Decode {
            path: error.path().to_string(),
            source: error.into_inner(),
        })?;
    decoder.end().map_err(|source| Error::Decode {
        path: String::new(),
        source,
    })?;
    value.validate()?;
    Ok(value)
}

/// Validate an edited document and encode it, without assigning a content digest.
pub fn to_vec<T: Serialize + Validate>(value: &T) -> Result<Vec<u8>, Error> {
    value.validate()?;
    serde_json::to_vec(value).map_err(Error::Encode)
}

#[cfg(feature = "distribution")]
pub(crate) fn null_vec<'de, D: serde::Deserializer<'de>, T: serde::Deserialize<'de>>(
    decoder: D,
) -> Result<Vec<T>, D::Error> {
    Ok(<Option<Vec<T>> as serde::Deserialize>::deserialize(decoder)?.unwrap_or_default())
}
