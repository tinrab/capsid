use std::{fs, path::Path};

use capsid_error::Result;
use capsid_model::Validate;
use serde::de::DeserializeOwned;

pub(crate) const MAX_DEFINITION_BYTES: u64 = 64 * 1024;

// Reads a workload, job-group, or pool definition from a TOML file.
pub(crate) fn read_definition<T>(path: &Path) -> Result<T>
where
    T: DeserializeOwned + Validate,
{
    let spec: T = capsid_host::read_toml(path, MAX_DEFINITION_BYTES)?;
    spec.validate()?;
    Ok(spec)
}

pub(crate) fn read_secret(path: &Path) -> Result<String> {
    let mut secret = fs::read_to_string(path)?;
    secret.truncate(secret.trim_end_matches(['\r', '\n']).len());
    Ok(secret)
}

#[cfg(test)]
mod tests;
