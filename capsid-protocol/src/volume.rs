use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{Error, Result, path};

pub const MAX_MOUNTS: usize = 8;

// Volumes and the dataset versions a VM reads, each on a drive of its own.
pub const MAX_DEVICES: usize = 16;

const RESERVED: [&str; 3] = ["/dev", "/proc", "/sys"];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mount {
    pub device: u8,

    pub target: String,

    pub read_only: bool,
}

pub fn validate_targets<'a>(targets: impl IntoIterator<Item = &'a str>) -> Result<()> {
    distinct(targets, MAX_MOUNTS)
}

fn distinct<'a>(targets: impl IntoIterator<Item = &'a str>, most: usize) -> Result<()> {
    let mut selected = BTreeSet::<&str>::new();
    for target in targets {
        if !path::is_guest_target(target, &RESERVED) {
            return Err(Error::invalid("invalid or reserved guest volume target"));
        }

        if selected.len() == most || selected.iter().any(|old| path::overlap(old, target)) {
            return Err(Error::invalid(format!(
                "a guest takes at most {most} distinct, non-overlapping mount targets"
            )));
        }

        selected.insert(target);
    }
    Ok(())
}

// The drives a VM mounts, and the directories where it writes new versions of
// datasets, all apart from each other.
pub fn validate_mounts(mounts: &[Mount], outputs: &[String]) -> Result<()> {
    distinct(
        mounts
            .iter()
            .map(|mount| mount.target.as_str())
            .chain(outputs.iter().map(String::as_str)),
        MAX_DEVICES + MAX_MOUNTS,
    )?;
    let mut devices = BTreeSet::new();
    for mount in mounts {
        if usize::from(mount.device) >= MAX_DEVICES || !devices.insert(mount.device) {
            return Err(Error::invalid("invalid or duplicate attached block device"));
        }
    }
    Ok(())
}
