use std::{
    fs::{File, OpenOptions},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::Path,
    process::Command,
};

use capsid_model::volume::Filesystem;

use capsid_error::{Error, Result};

const MIB: u64 = 1024 * 1024;

pub(crate) fn mib(count: u64) -> u64 {
    count.saturating_mul(MIB)
}

// Creates a private backing file with its whole size physically allocated.
pub(crate) fn allocate(path: &Path, bytes: u64) -> Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, bytes)?;
    file.sync_all()?;
    Ok(file)
}

// Some mkfs implementations discard or sparsify a fresh file, so a formatted
// backing reasserts its allocation before it is published.
pub(crate) fn reserve(file: &File, bytes: u64, what: &'static str) -> Result<()> {
    rustix::fs::fallocate(file, rustix::fs::FallocateFlags::empty(), 0, bytes)?;
    file.sync_all()?;
    if file.metadata()?.blocks().saturating_mul(512) < bytes {
        return Err(Error::internal(format!(
            "{what} did not retain its full physical allocation"
        )));
    }
    Ok(())
}

pub(crate) struct Ext4<'a> {
    pub filesystem: Filesystem,

    pub uid: u32,

    pub gid: u32,

    pub uuid: Option<String>,

    pub source: Option<&'a Path>,
}

impl Ext4<'_> {
    pub(crate) fn root() -> Self {
        Self {
            filesystem: Filesystem::Ext4,
            uid: 0,
            gid: 0,
            uuid: None,
            source: None,
        }
    }

    pub(crate) fn mkfs(&self, path: &Path) -> Command {
        let mut extended = format!(
            "root_owner={}:{},lazy_itable_init=0,lazy_journal_init=0,nodiscard",
            self.uid, self.gid
        );
        let mut command = Command::new("mkfs.ext4");
        command.args(["-q", "-F"]);
        if let Some(uuid) = &self.uuid {
            command.arg("-U").arg(uuid);
        }

        if self.filesystem == Filesystem::Ext4Quota {
            extended.push_str(",quotatype=usrquota");
            command.args(["-O", "quota", "-m", "10", "-i", "16384"]);
        }

        command.arg("-E").arg(extended);
        if let Some(source) = self.source {
            command.arg("-d").arg(source);
        }

        command.arg(path);
        command
    }
}
