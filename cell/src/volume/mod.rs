pub(crate) mod controller;
mod provision;
pub(crate) mod remote;

use std::path::{Path, PathBuf};

use cell_model::{VolumeId, volume::Filesystem};
pub(crate) use controller::Controller;
pub use provision::provision;

use crate::error::{Error, Result};

const EXT4_MAGIC: u64 = 0xef53;
const XFS_MAGIC: u64 = 0x5846_5342;
const BTRFS_MAGIC: u64 = 0x9123_683e;

pub(crate) fn directory(root: &Path, id: VolumeId) -> PathBuf {
    root.join("volumes").join(id.to_string())
}

pub(crate) fn check_backend(path: &Path) -> Result<()> {
    match rustix::fs::statfs(path)?.f_type as u64 {
        EXT4_MAGIC | XFS_MAGIC | BTRFS_MAGIC => Ok(()),
        _ => Err(Error::unsupported(
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}

pub(crate) const MAX_PROVISIONING_JOBS: usize = 2;

pub(crate) fn mkfs_options(filesystem: Filesystem) -> &'static [&'static str] {
    match filesystem {
        Filesystem::Ext4 => &[],
        Filesystem::Ext4Quota => &["-O", "quota", "-m", "10", "-i", "16384"],
    }
}
