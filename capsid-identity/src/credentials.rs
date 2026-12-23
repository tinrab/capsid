use std::path::Path;

use capsid_core::units::KIB;
use capsid_host::secret::read_private;
use serde::de::DeserializeOwned;

use crate::error::{Error, Result};

const MAX_CREDENTIAL_FILE_BYTES: u64 = 64 * KIB;

pub fn private_read<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let bytes = read_private(path, MAX_CREDENTIAL_FILE_BYTES)?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::corrupt("credential file does not parse").with_source(error))
}
