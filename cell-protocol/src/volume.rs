//! Bounded, boot-time mounting of explicitly attached local block devices.

use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, io};

/// Optional guest mount capability, independent of ordinary application launch.
pub const VERSION: u32 = crate::VERSION;
/// Initial local backend limit; shared workspaces have separate capabilities.
pub const MAX_MOUNTS: usize = 8;

/// One additional drive, in configuration order after the runtime's three disks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    /// Zero-based additional disk index, never a caller-selected device path.
    pub device: u8,
    /// Absolute directory inside the application root.
    pub target: String,
    /// Read-only guest mount, backed by a read-only Firecracker drive.
    pub read_only: bool,
}

/// Reject ambiguous paths, overlapping mounts, and runtime mount directories.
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
    /// Validate the complete boot-time mount set before filesystem side effects.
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
