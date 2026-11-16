use std::{
    io::{Error, ErrorKind, Result},
    path::Path,
};

pub const HISTORY_CAPACITY: usize = 16;

pub const COLLECTION_BATCH: usize = 8;

pub const METADATA_HEADROOM: u64 = 16 * 1024 * 1024;

#[cfg(target_os = "linux")]
pub(crate) fn admit_metadata(root: &Path) -> Result<()> {
    for name in ["controller.db", "worker.db"] {
        let space = rustix::fs::statvfs(root.join(name).as_path())?;
        if space.f_bavail.saturating_mul(space.f_frsize) < METADATA_HEADROOM {
            return Err(Error::new(
                ErrorKind::WouldBlock,
                "insufficient metadata disk headroom; free storage before starting another attempt",
            ));
        }
    }
    Ok(())
}
