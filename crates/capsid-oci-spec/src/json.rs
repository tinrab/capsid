use serde::{Serialize, de::DeserializeOwned};

use crate::{Error, Result, Validate};

pub fn from_slice<T: DeserializeOwned + Validate>(bytes: &[u8]) -> Result<T> {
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

pub fn to_vec<T: Serialize + Validate>(value: &T) -> Result<Vec<u8>> {
    value.validate()?;
    serde_json::to_vec(value).map_err(Error::Encode)
}
