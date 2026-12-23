use std::collections::BTreeMap;

use capsid_core::units::{KIB, bytes_usize};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result, identity,
    path::{is_absolute, is_component},
    secrets, validate_process_input,
};

// What a claim's environment and files may take together. They travel in the
// command that tells a worker of the claim; `capsid cp` copies larger files.
const MAX_SETTINGS_BYTES: usize = bytes_usize(32 * KIB);

pub(crate) const MAX_FILES: usize = 32;

// What a claim brings to the sandbox it gets. The application that waited there
// keeps its own environment; commands that start later see the claim's.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Settings {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub environment: BTreeMap<String, String>,

    #[serde(default, skip_serializing_if = "secrets::Delivery::is_empty")]
    pub secrets: secrets::Delivery,

    #[serde(default, skip_serializing_if = "identity::Delivery::is_empty")]
    pub identity: identity::Delivery,

    // The contents of files, by their absolute path in the guest.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub files: BTreeMap<String, String>,
}

impl Settings {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    pub fn validate(&self) -> Result<()> {
        validate_process_input(&[], &self.environment)?;
        self.secrets.validate()?;
        self.identity.validate()?;
        if self.files.len() > MAX_FILES {
            return Err(Error::invalid(format!(
                "a claim brings at most {MAX_FILES} files"
            )));
        }

        for path in self.files.keys() {
            if !is_absolute(path.as_bytes())
                || !path
                    .split('/')
                    .skip(1)
                    .all(|name| is_component(name.as_bytes()))
            {
                return Err(Error::invalid(format!(
                    "the claim's file {path} needs an absolute path without `.` or `..`"
                )));
            }
        }

        let bytes: usize = self
            .environment
            .iter()
            .chain(&self.files)
            .map(|(name, value)| name.len() + value.len())
            .sum();
        if bytes > MAX_SETTINGS_BYTES {
            return Err(Error::invalid(format!(
                "a claim's environment and files take at most {MAX_SETTINGS_BYTES} bytes; copy larger files with `capsid cp`"
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_file(path: &str, content: &str) -> Settings {
        Settings {
            files: BTreeMap::from([(path.to_owned(), content.to_owned())]),
            ..Settings::default()
        }
    }

    #[test]
    fn test_a_claims_files_have_plain_absolute_paths_and_a_bounded_size() {
        assert!(with_file("/work/task.json", "{}").validate().is_ok());
        for path in ["work", "/", "/work/", "/work/../etc/passwd", "/./work"] {
            assert!(with_file(path, "").validate().is_err(), "{path}");
        }
        let large = "x".repeat(MAX_SETTINGS_BYTES);
        assert!(with_file("/work/large", &large).validate().is_err());
    }
}
