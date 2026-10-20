//! Limits for historical application execution, independent of retained disks.

/// Host capability for bounded execution history and recognizable internal requests.
pub const VERSION: u32 = 1;
/// Explicit remote grants and durable cleanup receipts for old attempts.
pub const REMOTE_VERSION: u32 = 1;

/// Maximum completed historical attempts, excluding the current attempt.
/// Collection leaves one free slot so the next start can commit without growth.
pub const HISTORY_CAPACITY: usize = 16;
/// Maximum application histories collected during one controller iteration.
pub const COLLECTION_BATCH: usize = 8;
/// Free metadata filesystem bytes required before allocating another attempt.
pub const METADATA_HEADROOM: u64 = 16 * 1024 * 1024;

/// Preserve metadata headroom for observations, stop, and removal operations.
/// Replays and explicit stop/removal do not require this admission check.
#[cfg(target_os = "linux")]
pub(crate) fn admit_metadata(root: &std::path::Path) -> std::io::Result<()> {
    for name in ["controller.db", "worker.db"] {
        let space = rustix::fs::statvfs(root.join(name).as_path())?;
        if space.f_bavail.saturating_mul(space.f_frsize) < METADATA_HEADROOM {
            return Err(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                "insufficient metadata disk headroom; free storage before starting another attempt",
            ));
        }
    }
    Ok(())
}
