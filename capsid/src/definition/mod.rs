use std::{
    fs::{self, File},
    path::Path,
};

use capsid_core::units::KIB;
use capsid_error::{Error, Result};
use capsid_model::Validate;
use capsid_protocol::read_bounded;
use serde::de::DeserializeOwned;

pub(crate) const MAX_DEFINITION_BYTES: u64 = 64 * KIB;

// Reads a definition in TOML whose parts are checked later.
pub(crate) fn read_toml<T: DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(capsid_host::read_toml(path, MAX_DEFINITION_BYTES)?)
}

pub(crate) fn read_definition<T>(path: &Path) -> Result<T>
where
    T: DeserializeOwned + Validate,
{
    let spec: T = read_toml(path)?;
    spec.validate()?;
    Ok(spec)
}

pub(crate) fn read_text(path: &Path, most: u64) -> Result<String> {
    let bytes = read_bounded(File::open(path)?, most)?;
    String::from_utf8(bytes).map_err(|error| {
        Error::invalid(format!("{} is not UTF-8", path.display())).with_source(error)
    })
}

pub(crate) fn read_secret(path: &Path) -> Result<String> {
    let mut secret = fs::read_to_string(path)?;
    secret.truncate(secret.trim_end_matches(['\r', '\n']).len());
    Ok(secret)
}

#[cfg(test)]
mod tests;
