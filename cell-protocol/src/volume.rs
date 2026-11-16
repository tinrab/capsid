use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const MAX_MOUNTS: usize = 8;

const MAX_TARGET_BYTES: usize = 4096;

const MAX_COMPONENT_BYTES: usize = 255;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub device: u8,

    pub target: String,

    pub read_only: bool,
}

pub fn validate_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> Result<()> {
    let mut selected = BTreeSet::<&str>::new();
    for target in targets {
        let path = target
            .strip_prefix('/')
            .ok_or(Error::Invalid("volume target must be absolute"))?;
        if target.len() > MAX_TARGET_BYTES
            || path.is_empty()
            || path.split('/').any(|part| {
                part.is_empty() || part == "." || part == ".." || part.len() > MAX_COMPONENT_BYTES
            })
            || target.chars().any(char::is_control)
            || ["/dev", "/proc", "/sys"]
                .iter()
                .any(|reserved| target == *reserved || target.starts_with(&format!("{reserved}/")))
        {
            return Err(Error::Invalid("invalid or reserved guest volume target"));
        }

        if selected.len() == MAX_MOUNTS
            || selected.iter().any(|old| {
                target == *old
                    || target.starts_with(&format!("{old}/"))
                    || old.starts_with(&format!("{target}/"))
            })
        {
            return Err(Error::Invalid(
                "local block volumes require at most eight distinct, non-overlapping targets",
            ));
        }

        selected.insert(target);
    }
    Ok(())
}

pub fn validate_mounts(mounts: &[Mount]) -> Result<()> {
    validate_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
    let mut devices = BTreeSet::new();
    for mount in mounts {
        if usize::from(mount.device) >= MAX_MOUNTS || !devices.insert(mount.device) {
            return Err(Error::Invalid("invalid or duplicate attached block device"));
        }
    }
    Ok(())
}
