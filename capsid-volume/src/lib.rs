pub mod backup;
mod controller;
mod provision;
#[cfg(test)]
mod testing;
pub mod transfer;

use std::path::{Path, PathBuf};

use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::VolumeId;

pub use controller::{Catalog, Controller, reservation, reservations, reserves_resources};
pub use provision::run_provisioner;

const EXT4_MAGIC: u64 = 0xef53;

const XFS_MAGIC: u64 = 0x5846_5342;

const BTRFS_MAGIC: u64 = 0x9123_683e;

// The files in a volume's directory.
const CONFIG: &str = "config.json";

const DATA: &str = "data.ext4";

const FAILED: &str = "failed.json";

const PREPARED: &str = "prepared.json";

const READY: &str = "ready.json";

const STAGING: &str = "staging.ext4";

const WORKER: &str = "worker.json";

// The backing file an instance mounts.
pub fn data_file(root: &Path, id: VolumeId) -> PathBuf {
    root.volume(id).join(DATA)
}

pub fn check_backend(path: &Path) -> Result<()> {
    match rustix::fs::statfs(path)?.f_type as u64 {
        EXT4_MAGIC | XFS_MAGIC | BTRFS_MAGIC => Ok(()),
        _ => Err(Error::unsupported(
            "named local volumes require ext4, XFS, or Btrfs storage; shared, volatile, and unqualified filesystem backends are unsupported",
        )),
    }
}
