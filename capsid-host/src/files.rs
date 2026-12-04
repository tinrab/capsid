use std::{
    env,
    fs::{self, File, OpenOptions},
    io::{self, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
    str,
};

use capsid_model::Category;
use capsid_protocol::read_bounded;
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::error::{Categorized, Error, Result};

const MAX_STATE_FILE_BYTES: u64 = 512 * 1024;

// The jailer runs the VMM, and the files it opens, as the unprivileged nobody user.
pub const NOBODY: u32 = 65534;

pub fn chown_nobody(path: &Path) -> io::Result<()> {
    rustix::fs::chown(
        path,
        Some(rustix::fs::Uid::from_raw(NOBODY)),
        Some(rustix::fs::Gid::from_raw(NOBODY)),
    )?;
    Ok(())
}

pub fn fchown_nobody(file: &File) -> io::Result<()> {
    rustix::fs::fchown(
        file,
        Some(rustix::fs::Uid::from_raw(NOBODY)),
        Some(rustix::fs::Gid::from_raw(NOBODY)),
    )?;
    Ok(())
}

pub fn read_toml<T: DeserializeOwned>(path: &Path, max_bytes: u64) -> Result<T> {
    let bytes = read_bounded(File::open(path)?, max_bytes)?;
    let text = str::from_utf8(&bytes).map_err(|error| {
        Error::invalid(format!("{}: not UTF-8", path.display())).with_source(error)
    })?;
    toml::from_str(text).map_err(|error| Error::invalid(format!("{}: {error}", path.display())))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileKind {
    Missing,
    Regular,
    Other,
}

pub fn require_regular_file(path: &Path) -> Result<()> {
    match file_kind(path)? {
        FileKind::Regular => Ok(()),
        FileKind::Missing => Err(io::Error::from(io::ErrorKind::NotFound).into()),
        FileKind::Other => Err(Error::internal(format!(
            "state file is not a regular file: {}",
            path.display()
        ))),
    }
}

// The paths in a directory, sorted; a missing directory has none.
pub fn sorted_entries(path: &Path) -> Result<Vec<PathBuf>> {
    match fs::symlink_metadata(path).ignore_not_found()? {
        None => return Ok(Vec::new()),
        Some(metadata) if !metadata.is_dir() => {
            return Err(Error::internal("state directory is not a directory"));
        }
        Some(_) => {}
    }

    let mut paths = fs::read_dir(path)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<io::Result<Vec<_>>>()?;
    paths.sort();
    Ok(paths)
}

pub fn file_kind(path: &Path) -> io::Result<FileKind> {
    Ok(match fs::symlink_metadata(path).ignore_not_found()? {
        None => FileKind::Missing,
        Some(metadata) if metadata.file_type().is_file() => FileKind::Regular,
        Some(_) => FileKind::Other,
    })
}

// Whether anything, including a symlink, exists at the path.
pub fn present(path: &Path) -> io::Result<bool> {
    Ok(fs::symlink_metadata(path).ignore_not_found()?.is_some())
}

pub trait IgnoreNotFound<T> {
    type Error;

    fn ignore_not_found(self) -> Result<Option<T>, Self::Error>;
}

impl<T> IgnoreNotFound<T> for io::Result<T> {
    type Error = io::Error;

    fn ignore_not_found(self) -> io::Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl<T, E: Categorized> IgnoreNotFound<T> for Result<T, E> {
    type Error = E;

    fn ignore_not_found(self) -> Result<Option<T>, E> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(error) if error.category() == Category::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
}

// Shares the source's extents where the filesystem supports reflinks, and
// otherwise copies only its data extents, so holes stay holes.
pub fn clone_file(source: &File, target: &File) -> io::Result<()> {
    match rustix::fs::ioctl_ficlone(target, source) {
        Ok(()) => return Ok(()),
        Err(
            rustix::io::Errno::OPNOTSUPP
            | rustix::io::Errno::XDEV
            | rustix::io::Errno::INVAL
            | rustix::io::Errno::NOTTY
            | rustix::io::Errno::PERM,
        ) => {}
        Err(error) => return Err(error.into()),
    }

    let size = source.metadata()?.len();
    target.set_len(size)?;
    let mut offset = 0;
    while offset < size {
        let start = match rustix::fs::seek(source, rustix::fs::SeekFrom::Data(offset)) {
            Ok(start) => start,
            Err(rustix::io::Errno::NXIO) => break,
            Err(error) => return Err(error.into()),
        };
        let end = rustix::fs::seek(source, rustix::fs::SeekFrom::Hole(start))?.min(size);
        let (mut input, mut output) = (start, start);
        while input < end {
            let length = usize::try_from(end - input).unwrap_or(usize::MAX);
            let copied = rustix::fs::copy_file_range(
                source,
                Some(&mut input),
                target,
                Some(&mut output),
                length,
            )?;
            if copied == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }

        offset = end;
    }
    Ok(())
}

pub fn sync_directory(path: impl AsRef<Path>) -> io::Result<()> {
    File::open(path)?.sync_all()
}

pub fn sync_parent(path: &Path) -> io::Result<()> {
    sync_directory(parent(path)?)
}

pub fn remove_synced(path: &Path) -> io::Result<()> {
    fs::remove_file(path)?;
    sync_parent(path)
}

pub fn rename_durable(source: &Path, target: &Path) -> io::Result<()> {
    fs::rename(source, target)?;
    let target_parent = parent(target)?;
    sync_directory(target_parent)?;
    let source_parent = parent(source)?;
    if source_parent != target_parent {
        sync_directory(source_parent)?;
    }
    Ok(())
}

pub fn atomic_write(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let parent = parent(path)?;
    let temporary = parent.join(format!(".{}.tmp", Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        write(&mut file)?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        sync_directory(parent)
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

// Whether a directory entry is a temporary file `atomic_write` left behind.
pub fn is_atomic_temporary(name: &str) -> bool {
    name.strip_prefix('.')
        .and_then(|name| name.strip_suffix(".tmp"))
        .is_some_and(|id| id.parse::<Uuid>().is_ok())
}

pub fn atomic_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    atomic_write(path, |file| {
        serde_json::to_writer(&mut *file, value)?;
        file.write_all(b"\n")
    })
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let bytes = read_bounded(File::open(path)?, MAX_STATE_FILE_BYTES)?;
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn read_json_optional<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    read_json(path).ignore_not_found()
}

pub fn private_directory(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path).ignore_not_found()? {
        Some(metadata) => {
            if !metadata.is_dir()
                || metadata.uid() != rustix::process::geteuid().as_raw()
                || metadata.permissions().mode() & 0o077 != 0
            {
                return Err(Error::denied(format!(
                    "{} must be an owned private directory; existing directories are never chmodded implicitly",
                    path.display()
                )));
            }
            Ok(())
        }
        None => Ok(fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(path)?),
    }
}

// The first executable regular file named `name` on PATH.
pub fn find_executable(name: &str) -> Option<PathBuf> {
    let search = env::var_os("PATH")?;
    env::split_paths(&search)
        .map(|directory| directory.join(name))
        .find(|path| {
            fs::metadata(path)
                .is_ok_and(|metadata| metadata.is_file() && metadata.mode() & 0o111 != 0)
        })
}

fn parent(path: &Path) -> io::Result<&Path> {
    path.parent().ok_or_else(|| {
        Error::invalid(format!("{} has no parent directory", path.display())).into_io()
    })
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Seek, SeekFrom},
        os::unix::fs::MetadataExt,
    };

    use super::*;
    use crate::testing::Result;

    #[test]
    fn test_a_cloned_file_matches_its_source_keeps_holes_and_stays_independent() -> Result {
        let directory = tempfile::tempdir()?;
        let source_path = directory.path().join("source");
        let mut source = File::create(&source_path)?;
        source.write_all(b"head")?;
        source.seek(SeekFrom::Start(64 * 1024 * 1024))?;
        source.write_all(b"tail")?;
        source.sync_all()?;
        let source = File::open(&source_path)?;
        let target_path = directory.path().join("target");
        let target = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&target_path)?;
        clone_file(&source, &target)?;
        assert_eq!(fs::read(&target_path)?, fs::read(&source_path)?);
        assert!(target.metadata()?.blocks() * 512 < 16 * 1024 * 1024);
        fs::write(&target_path, b"changed")?;
        assert!(fs::read(&source_path)?.starts_with(b"head"));
        Ok(())
    }

    #[test]
    fn test_shared_directories_are_rejected_without_changing_their_permissions() -> Result {
        let directory = tempfile::tempdir()?;
        let shared = directory.path().join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755))?;
        assert!(private_directory(&shared).is_err());
        assert_eq!(fs::metadata(shared)?.permissions().mode() & 0o777, 0o755);
        Ok(())
    }
}
