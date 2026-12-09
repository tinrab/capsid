use std::{io, path::Path};

use rustix::fs;

// Free space a write must leave on the state filesystem, so that checkpoint
// captures and transfers never starve the instances that share it.
pub const DISK_HEADROOM: u64 = 20 * 1024 * 1024 * 1024;

pub fn available_disk_bytes(path: &Path) -> io::Result<u64> {
    let space = fs::statvfs(path)?;
    Ok(space.f_bavail.saturating_mul(space.f_frsize))
}

// Whether writing `bytes` more under `path` still leaves `DISK_HEADROOM` free.
pub fn keeps_disk_headroom(path: &Path, bytes: u64) -> io::Result<bool> {
    Ok(available_disk_bytes(path)?.saturating_sub(bytes) >= DISK_HEADROOM)
}
