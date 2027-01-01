use std::{ops::Deref, path::Path};

use serde::de::DeserializeOwned;

use crate::error::{Error, Result};

pub trait Validate {
    fn validate(&self) -> Result<()>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Valid<T>(T);

impl<T: Validate> Valid<T> {
    pub fn create(value: T) -> Result<Self> {
        value.validate()?;
        Ok(Self(value))
    }
}

impl<T> Valid<T> {
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> Deref for Valid<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

// Reads the TOML text of the file at `path` and checks it.
pub(crate) fn parse_file<T: DeserializeOwned + Validate>(path: &Path, text: &str) -> Result<T> {
    let invalid = || Error::invalid(format!("{} is not valid", path.display()));
    let file: T = toml::from_str(text).map_err(|error| invalid().with_source(error))?;
    file.validate()
        .map_err(|error| invalid().with_source(error))?;
    Ok(file)
}
