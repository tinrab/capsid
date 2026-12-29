use std::{io, path::Path};

use capsid_core::units::GIB;
use rustix::fs;
use serde::{Deserialize, Serialize};

use crate::{error::Result, files::read_json_optional, layout::StateRoot};

// Checkpoints may take this part of the filesystem.
const CHECKPOINT_PART: u64 = 4;

// This part of the filesystem stays free, but never more than the most.
const HEADROOM_PART: u64 = 10;

const MAX_DEFAULT_HEADROOM: u64 = 20 * GIB;

// What the operator set. The worker writes it into the state directory, where
// supervisors read it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageOptions {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_bytes: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headroom_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageLimits {
    // What checkpoints may take together.
    pub checkpoint_bytes: u64,

    // What a checkpoint or a transfer must leave free on the filesystem.
    pub headroom_bytes: u64,

    pub available_bytes: u64,
}

impl StorageLimits {
    pub fn load(root: &StateRoot) -> Result<Self> {
        let options: StorageOptions =
            read_json_optional(&root.storage_options())?.unwrap_or_default();
        let space = DiskSpace::of(root)?;
        Ok(Self {
            checkpoint_bytes: options
                .checkpoint_bytes
                .unwrap_or(space.total_bytes / CHECKPOINT_PART),
            headroom_bytes: options
                .headroom_bytes
                .unwrap_or_else(|| (space.total_bytes / HEADROOM_PART).min(MAX_DEFAULT_HEADROOM)),
            available_bytes: space.available_bytes,
        })
    }
}

// The filesystem that holds a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskSpace {
    pub total_bytes: u64,

    // What a process without root's reserve can still write.
    pub available_bytes: u64,

    // The unit in which the filesystem allocates.
    pub block_bytes: u64,
}

impl DiskSpace {
    pub fn of(path: &Path) -> io::Result<Self> {
        let space = fs::statvfs(path)?;
        Ok(Self {
            total_bytes: space.f_blocks.saturating_mul(space.f_frsize),
            available_bytes: space.f_bavail.saturating_mul(space.f_frsize),
            block_bytes: space.f_frsize,
        })
    }
}

pub fn available_disk_bytes(path: &Path) -> io::Result<u64> {
    Ok(DiskSpace::of(path)?.available_bytes)
}
