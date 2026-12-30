use std::{
    fs::{self, File},
    path::Path,
};

use capsid_core::units::KIB;
use capsid_error::{Error, Result};
use capsid_model::{Validate, image::build};
use capsid_protocol::read_bounded;
use serde::de::DeserializeOwned;
use toml::de::Error as TomlError;

pub(crate) const MAX_DEFINITION_BYTES: u64 = 64 * KIB;

// Reads a definition in TOML whose parts are checked later.
pub(crate) fn read_toml<T: DeserializeOwned>(path: &Path) -> Result<T> {
    read_toml_within(path, MAX_DEFINITION_BYTES)
}

// `read_toml` for a file that may be larger than a definition.
pub(crate) fn read_toml_within<T: DeserializeOwned>(path: &Path, limit: u64) -> Result<T> {
    toml::from_str(&read_text(path, limit)?).map_err(|error| unparsed(path, error))
}

pub(crate) fn read_definition<T>(path: &Path) -> Result<T>
where
    T: DeserializeOwned + Validate,
{
    let spec: T = read_toml(path)?;
    spec.validate()?;
    Ok(spec)
}

// Reads a definition of something that runs an image, and how that is built.
pub(crate) fn read_manifest<T>(path: &Path) -> Result<(T, Option<build::Spec>)>
where
    T: DeserializeOwned + Validate,
{
    let text = read_text(path, MAX_DEFINITION_BYTES)?;
    let mut table: toml::Table = toml::from_str(&text).map_err(|error| unparsed(path, error))?;
    let build = build::Spec::take(&mut table)?;
    let spec: T = match &build {
        Some(_) => table.try_into(),
        // An error in the text says on which line it is.
        None => toml::from_str(&text),
    }
    .map_err(|error| unparsed(path, error))?;
    spec.validate()?;
    let directory = path.parent().unwrap_or_else(|| Path::new(""));
    Ok((spec, build.map(|build| build.within(directory))))
}

fn unparsed(path: &Path, error: TomlError) -> Error {
    Error::invalid(format!("{} does not parse", path.display())).with_source(error)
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
