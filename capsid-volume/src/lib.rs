pub mod backup;
pub mod controller;
pub mod provision;
pub mod transfer;

use std::path::{Path, PathBuf};

use capsid_model::VolumeId;
pub use controller::Controller;
pub use provision::run as run_provisioner;

use capsid_error::{Error, Result};

const EXT4_MAGIC: u64 = 0xef53;
const XFS_MAGIC: u64 = 0x5846_5342;
const BTRFS_MAGIC: u64 = 0x9123_683e;

pub fn directory(root: &Path, id: VolumeId) -> PathBuf {
    root.join("volumes").join(id.to_string())
}

pub fn check_backend(path: &Path) -> Result<()> {
    match rustix::fs::statfs(path)?.f_type as u64 {
        EXT4_MAGIC | XFS_MAGIC | BTRFS_MAGIC => Ok(()),
        _ => Err(Error::unsupported(
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}
