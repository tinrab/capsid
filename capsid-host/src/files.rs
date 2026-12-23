use std::{
    env,
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt as _},
    path::{Path, PathBuf},
    str::FromStr,
    time::{Duration, SystemTime},
};

use capsid_core::{IgnoreNotFound, files, units::KIB};
use capsid_protocol::read_bounded;
use rustix::{
    fs::{
        Gid, Mode, OFlags, SeekFrom, Uid, chown, copy_file_range, fchown, ioctl_ficlone, open, seek,
    },
    io::Errno,
};
use serde::{Serialize, de::DeserializeOwned};

use crate::{
    conversion::to_usize,
    error::{Error, Result},
};

// The unit of `st_blocks`.
const BLOCK_BYTES: u64 = 512;

const MAX_STATE_FILE_BYTES: u64 = 512 * KIB;

// The jailer runs the VMM, and the files it opens, as the unprivileged nobody user.
pub const NOBODY: u32 = 65534;

// Staging that a failed transfer, capture, or push left behind, and a pushed
// file that nothing names yet, are removed only once this long has passed
// since they were last written.
pub const STAGING_GRACE: Duration = Duration::from_mins(10);

// What a directory scan does with an entry whose name does not parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Entries {
    // The directory holds only named entries; another one is corrupt state.
    Strict,

    // Other entries, such as staging and temporary files, are passed over.
    Skip,
}

// Creates a file that did not exist, readable only by its owner; a symlink at
// the path fails the open.
pub fn create_private(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(OFlags::NOFOLLOW.bits().cast_signed())
        .open(path)
}

pub fn chown_nobody(path: &Path) -> io::Result<()> {
    chown(
        path,
        Some(Uid::from_raw(NOBODY)),
        Some(Gid::from_raw(NOBODY)),
    )?;
    Ok(())
}

pub fn fchown_nobody(file: &File) -> io::Result<()> {
    fchown(
        file,
        Some(Uid::from_raw(NOBODY)),
        Some(Gid::from_raw(NOBODY)),
    )?;
    Ok(())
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
        FileKind::Other => Err(Error::corrupt(format!(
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
            return Err(Error::corrupt(format!(
                "{} is not a directory",
                path.display()
            )));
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

// Shares the source's extents where the filesystem supports reflinks, and
// otherwise copies only its data extents, so holes stay holes.
pub fn clone_file(source: &File, target: &File) -> Result<()> {
    if share_extents(source, target)? {
        return Ok(());
    }

    let size = source.metadata()?.len();
    target.set_len(size)?;
    let mut offset = 0;
    while offset < size {
        let start = match seek(source, SeekFrom::Data(offset)) {
            Ok(start) => start,
            Err(Errno::NXIO) => break,
            Err(error) => return Err(error.into()),
        };
        let end = seek(source, SeekFrom::Hole(start))?.min(size);
        let (mut input, mut output) = (start, start);
        while input < end {
            let length = to_usize(end - input, "copy length")?;
            let copied =
                copy_file_range(source, Some(&mut input), target, Some(&mut output), length)?;
            if copied == 0 {
                return Err(io::Error::from(io::ErrorKind::UnexpectedEof).into());
            }
        }

        offset = end;
    }
    Ok(())
}

// Has `target` share the blocks of `source`, if the filesystem can.
fn share_extents(source: &File, target: &File) -> Result<bool> {
    match ioctl_ficlone(target, source) {
        Ok(()) => Ok(true),
        Err(Errno::OPNOTSUPP | Errno::XDEV | Errno::INVAL | Errno::NOTTY | Errno::PERM) => {
            Ok(false)
        }
        Err(error) => Err(error.into()),
    }
}

// The bytes that a clone of `source` in `directory` copies, which are none on a
// filesystem whose files can share blocks.
pub fn cloned_bytes(source: &Path, directory: &Path) -> Result<u64> {
    let source = File::open(source)?;
    let probe = File::from(open(
        directory,
        OFlags::TMPFILE | OFlags::WRONLY | OFlags::CLOEXEC,
        Mode::RUSR | Mode::WUSR,
    )?);
    if share_extents(&source, &probe)? {
        return Ok(0);
    }
    Ok(allocated(&source.metadata()?))
}

// The bytes a file takes on disk, without its holes.
pub fn allocated(metadata: &Metadata) -> u64 {
    metadata.blocks().saturating_mul(BLOCK_BYTES)
}

// The same for all files of a directory, where a missing directory takes
// nothing and a file may go away while this counts.
pub fn allocated_in(directory: &Path) -> io::Result<u64> {
    let Some(entries) = fs::read_dir(directory).ignore_not_found()? else {
        return Ok(0);
    };
    let mut bytes = 0_u64;
    for entry in entries {
        if let Some(metadata) = entry?.metadata().ignore_not_found()? {
            bytes = bytes.saturating_add(allocated(&metadata));
        }
    }
    Ok(bytes)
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

// Removes a directory with all it holds, if it is there.
pub fn remove_tree(path: &Path) -> io::Result<()> {
    if fs::remove_dir_all(path).ignore_not_found()?.is_some() {
        sync_parent(path)?;
    }
    Ok(())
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

pub fn atomic_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    files::atomic_write(path, |file| {
        serde_json::to_writer(&mut *file, value)?;
        file.write_all(b"\n")
    })
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    read_json_within(path, MAX_STATE_FILE_BYTES)
}

// `read_json` for a file that may be larger than other state.
pub fn read_json_within<T: DeserializeOwned>(path: &Path, limit: u64) -> io::Result<T> {
    let bytes = read_bounded(File::open(path)?, limit).map_err(|error| {
        if error.kind() == io::ErrorKind::FileTooLarge {
            Error::corrupt(format!("{} exceeds {limit} bytes", path.display())).into_io()
        } else {
            error
        }
    })?;
    serde_json::from_slice(&bytes).map_err(|error| {
        Error::corrupt(format!("{} does not parse", path.display()))
            .with_source(error)
            .into_io()
    })
}

pub fn read_json_optional<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    read_json(path).ignore_not_found()
}

// A stored record that carries the schema version it was written with.
pub trait Versioned: DeserializeOwned {
    const SCHEMA_VERSION: u32;

    fn schema_version(&self) -> u32;
}

// Implements `Versioned` for records whose `schema_version` field holds the
// given version.
#[macro_export]
macro_rules! versioned {
    ($($record:ty => $version:expr),+ $(,)?) => {$(
        impl $crate::Versioned for $record {
            const SCHEMA_VERSION: u32 = $version;

            fn schema_version(&self) -> u32 {
                self.schema_version
            }
        }
    )+};
}

// Reads a record and refuses one written with another schema version.
pub fn read_record<T: Versioned>(path: &Path) -> Result<T> {
    let record: T = read_json(path)?;
    if record.schema_version() != T::SCHEMA_VERSION {
        return Err(Error::corrupt(format!(
            "{} has schema version {}, expected {}",
            path.display(),
            record.schema_version(),
            T::SCHEMA_VERSION
        )));
    }
    Ok(record)
}

pub fn read_record_optional<T: Versioned>(path: &Path) -> Result<Option<T>> {
    read_record(path).ignore_not_found()
}

// What the last part of a path names, if it parses as `T`.
pub fn parsed_name<T: FromStr>(path: &Path) -> Option<T> {
    path.file_name()?.to_str()?.parse().ok()
}

// The entries of a directory whose names parse as `T`, sorted by path; a
// missing directory has none.
pub fn named_entries<T: FromStr>(path: &Path, entries: Entries) -> Result<Vec<(T, PathBuf)>> {
    let mut named = Vec::new();
    for path in sorted_entries(path)? {
        match (parsed_name(&path), entries) {
            (Some(id), _) => named.push((id, path)),
            (None, Entries::Skip) => {}
            (None, Entries::Strict) => {
                return Err(Error::corrupt(format!(
                    "unexpected state entry {}",
                    path.display()
                )));
            }
        }
    }
    Ok(named)
}

// Whether the path was last modified at least `age` ago; a time in the future
// counts as new, and a path that is gone, such as a temporary file since
// renamed, has nothing left to sweep.
pub fn older_than(path: &Path, age: Duration) -> io::Result<bool> {
    let Some(metadata) = fs::symlink_metadata(path).ignore_not_found()? else {
        return Ok(false);
    };
    let modified = metadata.modified()?;
    Ok(SystemTime::now()
        .duration_since(modified)
        .is_ok_and(|elapsed| elapsed >= age))
}

// Removes the temporary files that atomic writes cut off by a crash left in
// `directory`, once `STAGING_GRACE` has passed.
pub fn sweep_temporaries(directory: &Path) -> Result<()> {
    for path in sorted_entries(directory)? {
        let temporary = path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(files::is_atomic_temporary);
        if temporary && older_than(&path, STAGING_GRACE)? {
            fs::remove_file(&path).ignore_not_found()?;
        }
    }
    Ok(())
}

// Shares the extents of the regular file at `source` with a new private file
// at `target`, and returns the target open for writing. With `expected_len`,
// a source of another length fails, which guards a clone against a file
// replaced since it was checked.
pub fn clone_private(source: &Path, target: &Path, expected_len: Option<u64>) -> Result<File> {
    let input = File::from(open(
        source,
        OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )?);
    let metadata = input.metadata()?;
    if !metadata.is_file() || expected_len.is_some_and(|expected| metadata.len() != expected) {
        return Err(Error::invalid(format!(
            "{} changed before it was cloned",
            source.display()
        )));
    }

    let output = create_private(target)?;
    clone_file(&input, &output)?;
    Ok(output)
}

// The first executable regular file named `name` on PATH.
pub fn find_executable(name: &str) -> Option<PathBuf> {
    let search: Vec<PathBuf> = env::split_paths(&env::var_os("PATH")?).collect();
    find_executable_in(&search, name)
}

pub fn find_executable_in(directories: &[PathBuf], name: &str) -> Option<PathBuf> {
    directories
        .iter()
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

    use capsid_core::{Category, io_category, testing::Result};

    use super::*;

    #[test]
    fn test_only_a_path_that_is_still_there_is_old() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("staged");
        fs::write(&path, b"staged")?;
        assert!(older_than(&path, Duration::ZERO)?);
        assert!(!older_than(&path, STAGING_GRACE)?);
        fs::remove_file(&path)?;
        assert!(!older_than(&path, Duration::ZERO)?);
        Ok(())
    }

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
    fn test_a_damaged_state_file_is_named_and_not_the_callers_fault() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("state.json");
        fs::write(&path, b"{")?;
        let error = read_json::<u32>(&path).err().ok_or("a damaged file read")?;
        assert_eq!(io_category(&error), Category::Internal);
        assert!(error.to_string().contains("state.json"));
        Ok(())
    }
}
