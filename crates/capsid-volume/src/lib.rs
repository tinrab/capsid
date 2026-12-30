pub mod backup;
mod controller;
mod conversion;
mod fill;
mod growth;
mod provision;
#[cfg(test)]
mod testing;
pub mod transfer;

use std::path::Path;

use capsid_error::{Error, Result};
use rustix::fs;

pub use controller::{Controller, reservation, reservations};
pub use fill::{fill, overwrite};
pub use growth::grow;
pub use provision::{filesystem, run_provisioner};

use crate::conversion::to_u64;

const EXT4_MAGIC: u64 = 0xef53;

const XFS_MAGIC: u64 = 0x5846_5342;

const BTRFS_MAGIC: u64 = 0x9123_683e;

pub fn check_backend(path: &Path) -> Result<()> {
    match to_u64(fs::statfs(path)?.f_type, "filesystem type")? {
        EXT4_MAGIC | XFS_MAGIC | BTRFS_MAGIC => Ok(()),
        _ => Err(Error::unsupported(
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}
