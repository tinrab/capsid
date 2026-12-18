use std::{
    fs::{self, File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Command,
};

use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_model::volume::Filesystem;
use rustix::fs::{FallocateFlags, fallocate};
use uuid::Uuid;

// The inode ratio of a quota volume whose caller sets none.
const QUOTA_BYTES_PER_INODE: u32 = 16_384;

// Creates a private backing file with its whole size physically allocated.
pub fn allocate(path: &Path, bytes: u64) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    fallocate(&file, FallocateFlags::empty(), 0, bytes)?;
    file.sync_all()?;
    Ok(file)
}

// Some mkfs implementations discard or sparsify a fresh file, so a formatted
// backing reasserts its allocation before it is published.
pub fn reserve(file: &File, bytes: u64, what: &'static str) -> Result<()> {
    fallocate(file, FallocateFlags::empty(), 0, bytes)?;
    file.sync_all()?;
    if file.metadata()?.blocks().saturating_mul(512) < bytes {
        return Err(Error::internal(format!(
            "{what} did not retain its full physical allocation"
        )));
    }
    Ok(())
}

// The bytes that the files at paths already occupy on disk, so a reservation
// charges only what staging has yet to allocate; a missing file counts as
// none.
pub fn allocated_bytes(paths: &[PathBuf]) -> Result<u64> {
    let mut allocated = 0_u64;
    for path in paths {
        match fs::symlink_metadata(path).ignore_not_found()? {
            Some(metadata) if metadata.is_file() => {
                allocated = allocated.saturating_add(metadata.blocks().saturating_mul(512));
            }
            Some(_) => return Err(Error::internal("disk staging is not a regular file")),
            None => {}
        }
    }
    Ok(allocated)
}

pub struct Ext4<'a> {
    pub filesystem: Filesystem,

    pub uid: u32,

    pub gid: u32,

    pub uuid: Option<Uuid>,

    pub source: Option<&'a Path>,

    // One inode for this many bytes, for a disk of many small files; mke2fs
    // picks by the disk's size when not set.
    pub bytes_per_inode: Option<u32>,
}

impl Ext4<'_> {
    pub fn root() -> Self {
        Self {
            filesystem: Filesystem::Ext4,
            uid: 0,
            gid: 0,
            uuid: None,
            source: None,
            bytes_per_inode: None,
        }
    }

    pub fn mkfs(&self, path: &Path) -> Command {
        let mut extended = format!(
            "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0,nodiscard",
            self.uid, self.gid
        );
        let mut command = Command::new("mkfs.ext4");
        command.args(["-q", "-F"]);
        if let Some(uuid) = self.uuid {
            command.arg("-U").arg(uuid.to_string());
        }

        let quota = self.filesystem == Filesystem::Ext4Quota;
        if quota {
            extended.push_str(",quotatype=usrquota");
            command.args(["-O", "quota", "-m", "10"]);
        }

        let default_ratio = quota.then_some(QUOTA_BYTES_PER_INODE);
        if let Some(ratio) = self.bytes_per_inode.or(default_ratio) {
            command.arg("-i").arg(ratio.to_string());
        }

        command.arg("-E").arg(extended);
        if let Some(source) = self.source {
            command.arg("-d").arg(source);
        }

        command.arg(path);
        command
    }
}
