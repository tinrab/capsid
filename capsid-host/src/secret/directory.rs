use std::{
    fmt::Write as _,
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

use aws_lc_rs::digest::{SHA256, digest};
use capsid_core::{IgnoreNotFound, len_u64};
use rustix::{fs::statfs, io::Errno, process};

use crate::{
    error::{Error, Result},
    secret::{KEY_BYTES, SealingKey, read_private},
};

const MEMORY: &str = "/dev/shm";

const TMPFS_MAGIC: u64 = 0x0102_1994;

// The host's directory of keys that must never reach a disk: a tmpfs that
// a host boot empties, private to the daemon's user, one for each state
// root. The worker hands a supervisor a checkpoint's key here, and the host
// key of setup snapshots lives here.
#[derive(Debug, Clone)]
pub struct KeyDirectory(PathBuf);

impl KeyDirectory {
    pub fn of(root: &Path) -> Self {
        let name = digest(&SHA256, root.as_os_str().as_encoded_bytes());
        let name = name.as_ref()[..8]
            .iter()
            .fold(String::new(), |mut text, byte| {
                let _ = write!(text, "{byte:02x}");
                text
            });
        Self::at(Path::new(MEMORY).join(format!("capsid-{name}")))
    }

    pub fn at(path: PathBuf) -> Self {
        Self(path)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }

    // Whether the directory's filesystem keeps its files in memory.
    pub fn in_memory(&self) -> Result<bool> {
        let parent = self.0.parent().unwrap_or(&self.0);
        match statfs(parent) {
            Ok(found) => Ok(u64::try_from(found.f_type).ok() == Some(TMPFS_MAGIC)),
            Err(Errno::NOENT) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    // Writes `key` under `name`, replacing an earlier one.
    pub fn write(&self, name: &str, key: &SealingKey) -> Result<()> {
        self.create()?;
        let path = self.0.join(name);
        let temporary = self.0.join(format!(".{name}.tmp"));
        fs::remove_file(&temporary).ignore_not_found()?;
        let mut file = File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(key.expose())?;
        fs::rename(&temporary, &path)?;
        Ok(())
    }

    // Writes a new random key under `name` unless one is there.
    pub fn ensure(&self, name: &str) -> Result<()> {
        self.create()?;
        if self.0.join(name).try_exists()? {
            return Ok(());
        }

        self.write(name, &SealingKey::random()?)
    }

    pub fn read(&self, name: &str) -> Result<Option<SealingKey>> {
        self.check()?;
        let Some(bytes) =
            read_private(&self.0.join(name), len_u64(KEY_BYTES)).ignore_not_found()?
        else {
            return Ok(None);
        };
        SealingKey::from_bytes(&bytes).map(Some)
    }

    // Reads the key under `name` and removes it, so it is read once.
    pub fn take(&self, name: &str) -> Result<Option<SealingKey>> {
        let key = self.read(name)?;
        self.remove(name)?;
        Ok(key)
    }

    pub fn remove(&self, name: &str) -> Result<()> {
        fs::remove_file(self.0.join(name)).ignore_not_found()?;
        Ok(())
    }

    fn create(&self) -> Result<()> {
        match fs::DirBuilder::new().mode(0o700).create(&self.0) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error.into()),
        }
        self.check()
    }

    fn check(&self) -> Result<()> {
        let Some(metadata) = fs::symlink_metadata(&self.0).ignore_not_found()? else {
            return Ok(());
        };
        if !metadata.is_dir()
            || metadata.uid() != process::geteuid().as_raw()
            || metadata.mode() & 0o077 != 0
        {
            return Err(Error::denied(
                "the host key directory is not a private directory of this user",
            ));
        }
        Ok(())
    }
}
