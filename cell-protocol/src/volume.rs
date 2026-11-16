use std::{collections::BTreeSet, io};

use serde::{Deserialize, Serialize};

pub const VERSION: u32 = crate::VERSION;

pub const MAX_MOUNTS: usize = 8;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub device: u8,

    pub target: String,

    pub read_only: bool,
}

pub fn validate_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> io::Result<()> {
    let mut selected = BTreeSet::<&str>::new();
    for target in targets {
        let path = target
            .strip_prefix('/')
            .ok_or_else(|| io::Error::other("volume target must be absolute"))?;
        if target.len() > 4096
            || path.is_empty()
            || path
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == ".." || part.len() > 255)
            || target.chars().any(char::is_control)
            || ["/dev", "/proc", "/sys"]
                .iter()
                .any(|reserved| target == *reserved || target.starts_with(&format!("{reserved}/")))
        {
            return Err(io::Error::other("invalid or reserved guest volume target"));
        }

        if selected.len() == MAX_MOUNTS
            || selected.iter().any(|old| {
                target == *old
                    || target.starts_with(&format!("{old}/"))
                    || old.starts_with(&format!("{target}/"))
            })
        {
            return Err(io::Error::other(
                "local block volumes require at most eight distinct, non-overlapping targets",
            ));
        }

        selected.insert(target);
    }
    Ok(())
}

impl Mount {
    pub fn validate_all(mounts: &[Self]) -> io::Result<()> {
        validate_targets(mounts.iter().map(|mount| mount.target.as_str()))?;
        let mut devices = BTreeSet::new();
        for mount in mounts {
            if usize::from(mount.device) >= MAX_MOUNTS || !devices.insert(mount.device) {
                return Err(io::Error::other(
                    "invalid or duplicate attached block device",
                ));
            }
        }
        Ok(())
    }
}
