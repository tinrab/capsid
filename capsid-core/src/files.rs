use std::{
    error::Error as StdError,
    fmt,
    fs::{self, DirBuilder, File},
    io::{self, Read, Seek, SeekFrom},
    os::{
        fd::{AsFd, OwnedFd},
        unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt},
    },
    path::{Path, PathBuf},
};

use rustix::{
    fs::{AtFlags, CWD, Mode, OFlags, fstat, fsync, mkdirat, open, openat, renameat, unlinkat},
    io::Errno,
    path::Arg,
    process,
};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::{
    IgnoreNotFound,
    error::{Category, Failure},
    len_u64,
};

const PRIVATE_FILE_MODE: u32 = 0o600;

const PRIVATE_DIRECTORY_MODE: u32 = 0o700;

const GROUP_AND_OTHER_BITS: u32 = 0o077;

// Group and other access, and the setuid, setgid, and sticky bits.
const NOT_PRIVATE_BITS: u32 = 0o7077;

const NOT_PRIVATE: &str = "a private file must be an owned bounded regular file with one link and no group or other access";

const PRIVATE_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

const TEMPORARY_SUFFIX: &str = ".tmp";

#[derive(Debug)]
enum FileError {
    NoParent(PathBuf),
    NotPrivate(Option<PathBuf>),
}

impl fmt::Display for FileError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoParent(path) => write!(formatter, "{} has no parent directory", path.display()),
            Self::NotPrivate(Some(path)) => write!(
                formatter,
                "{} must be a private directory owned by this user; existing directories are never chmodded implicitly",
                path.display()
            ),
            Self::NotPrivate(None) => {
                formatter.write_str("directory must be private and owned by this user")
            }
        }
    }
}

impl StdError for FileError {}

// Replaces the file at `path` with what `write` produces, readable only by
// its owner, so a crash leaves either the old file or the new one.
pub fn atomic_write(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            FileError::NoParent(path.to_owned()),
        ));
    };
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let directory = openat(
        CWD,
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?;
    atomic_write_at(&directory, name, PRIVATE_FILE_MODE, write)
}

pub fn atomic_write_at(
    directory: impl AsFd,
    name: impl Arg + Copy,
    mode: u32,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let directory = directory.as_fd();
    let temporary = format!(".{}{TEMPORARY_SUFFIX}", Uuid::new_v4());
    let result = (|| {
        let mut file = File::from(openat(
            directory,
            temporary.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(mode),
        )?);
        write(&mut file)?;
        file.sync_all()?;
        renameat(directory, temporary.as_str(), directory, name)?;
        fsync(directory)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = unlinkat(directory, temporary.as_str(), AtFlags::empty());
    }
    result
}

// Whether a directory entry is a temporary file that an atomic write left behind.
pub fn is_atomic_temporary(name: &str) -> bool {
    name.strip_prefix('.')
        .and_then(|name| name.strip_suffix(TEMPORARY_SUFFIX))
        .is_some_and(|id| id.parse::<Uuid>().is_ok())
}

pub fn private_directory(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path).ignore_not_found()? {
        Some(metadata) if metadata.is_dir() && owned_privately(metadata.uid(), metadata.mode()) => {
            Ok(())
        }
        Some(_) => Err(not_private(Some(path))),
        None => DirBuilder::new()
            .recursive(true)
            .mode(PRIVATE_DIRECTORY_MODE)
            .create(path),
    }
}

// Opens the private directory `name` under `parent`, creating it if it is
// missing.
pub fn private_directory_at(parent: impl AsFd, name: impl Arg + Copy) -> io::Result<OwnedFd> {
    let parent = parent.as_fd();
    ensure_directory_at(parent, name, PRIVATE_DIRECTORY_MODE)?;
    let directory = directory_at(parent, name)?;
    require_private(&directory)?;
    Ok(directory)
}

pub fn require_private(directory: impl AsFd) -> io::Result<()> {
    let stat = fstat(directory)?;
    if owned_privately(stat.st_uid, stat.st_mode) {
        Ok(())
    } else {
        Err(not_private(None))
    }
}

// Creates the directory `name` under `parent`, keeping one that exists.
pub fn ensure_directory_at(parent: impl AsFd, name: impl Arg, mode: u32) -> io::Result<()> {
    match mkdirat(parent, name, Mode::from_raw_mode(mode)) {
        Ok(()) | Err(Errno::EXIST) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// Opens the directory `name` under `parent` without following a symlink.
pub fn directory_at(parent: impl AsFd, name: impl Arg) -> io::Result<OwnedFd> {
    Ok(openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?)
}

// Reads a file that holds a credential or a key. The file must be a regular
// file reached without following a final link, owned by the effective user,
// with no group or other access and no setuid, setgid, or sticky bit, at most
// one link, and at most `max_bytes`. A second hard link would let a user who can
// write elsewhere on the filesystem keep or swap the file.
pub fn read_private(path: &Path, max_bytes: u64) -> io::Result<Zeroizing<Vec<u8>>> {
    read_checked(
        File::from(open(path, PRIVATE_FLAGS, Mode::empty())?),
        max_bytes,
    )
}

// As `read_private`, for `name` inside an already opened `directory`.
pub fn read_private_at(
    directory: impl AsFd,
    name: impl Arg,
    max_bytes: u64,
) -> io::Result<Zeroizing<Vec<u8>>> {
    read_checked(
        File::from(openat(directory, name, PRIVATE_FLAGS, Mode::empty())?),
        max_bytes,
    )
}

fn read_checked(file: File, max_bytes: u64) -> io::Result<Zeroizing<Vec<u8>>> {
    let denied = || Failure::new(Category::PermissionDenied, NOT_PRIVATE).into_io();
    let metadata = file.metadata()?;
    // No links means an atomic write replaced the file after it was opened;
    // the reader still holds the whole earlier version.
    if !metadata.is_file()
        || metadata.uid() != process::geteuid().as_raw()
        || metadata.mode() & NOT_PRIVATE_BITS != 0
        || metadata.nlink() > 1
        || metadata.len() > max_bytes
    {
        return Err(denied());
    }

    // Sized up front so the buffer never reallocates and leaves an unzeroed copy.
    let capacity = usize::try_from(metadata.len())
        .map_err(io::Error::other)?
        .saturating_add(1);
    let mut bytes = Zeroizing::new(Vec::with_capacity(capacity));
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if len_u64(bytes.len()) > max_bytes {
        return Err(denied());
    }
    Ok(bytes)
}

// The size of the block device that `file` is open on, whose metadata says 0.
pub fn block_device_bytes(file: &File) -> io::Result<u64> {
    if !file.metadata()?.file_type().is_block_device() {
        return Err(Failure::new(Category::InvalidInput, "not a block device").into_io());
    }

    let mut device = file;
    let position = device.stream_position()?;
    let bytes = device.seek(SeekFrom::End(0))?;
    device.seek(SeekFrom::Start(position))?;
    Ok(bytes)
}

fn owned_privately(uid: u32, mode: u32) -> bool {
    uid == process::geteuid().as_raw() && mode & GROUP_AND_OTHER_BITS == 0
}

fn not_private(path: Option<&Path>) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        FileError::NotPrivate(path.map(Path::to_owned)),
    )
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;
    use crate::{io_category, testing::Result};

    #[test]
    fn test_atomic_writes_replace_the_file_and_leave_no_temporary() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("record.json");
        atomic_write(&path, |file| io::Write::write_all(file, b"first"))?;
        let handle = File::open(directory.path())?;
        atomic_write_at(&handle, "record.json", 0o600, |file| {
            io::Write::write_all(file, b"second")
        })?;
        assert_eq!(fs::read(&path)?, b"second");
        assert_eq!(fs::read_dir(directory.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn test_a_failed_atomic_write_keeps_the_old_file_and_removes_its_temporary() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("record.json");
        fs::write(&path, b"old")?;
        let failed = atomic_write(&path, |_| Err(io::ErrorKind::Interrupted.into()));
        assert!(failed.is_err());
        assert_eq!(fs::read(&path)?, b"old");
        assert_eq!(fs::read_dir(directory.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn test_only_atomic_write_temporaries_are_recognized() {
        assert!(is_atomic_temporary(&format!(".{}.tmp", Uuid::new_v4())));
        assert!(!is_atomic_temporary(".record.tmp"));
        assert!(!is_atomic_temporary("record.json"));
    }

    #[test]
    fn test_shared_directories_are_rejected_without_changing_their_permissions() -> Result {
        let directory = tempfile::tempdir()?;
        let shared = directory.path().join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, fs::Permissions::from_mode(0o755))?;
        assert!(private_directory(&shared).is_err());
        assert!(private_directory_at(File::open(directory.path())?, "shared").is_err());
        assert_eq!(fs::metadata(shared)?.permissions().mode() & 0o777, 0o755);
        Ok(())
    }

    #[test]
    fn test_private_directories_are_created_for_this_user_alone() -> Result {
        let directory = tempfile::tempdir()?;
        let nested = directory.path().join("a/b");
        private_directory(&nested)?;
        private_directory(&nested)?;
        assert_eq!(fs::metadata(&nested)?.permissions().mode() & 0o777, 0o700);
        private_directory_at(File::open(directory.path())?, "c")?;
        Ok(())
    }

    #[test]
    fn test_private_read_accepts_an_owned_file_and_rejects_links_modes_and_oversize() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("key");
        atomic_write(&path, |file| io::Write::write_all(file, &[7; 32]))?;
        assert_eq!(read_private(&path, 32)?.as_slice(), &[7; 32]);
        assert_eq!(
            read_private(&path, 31).map_err(|error| io_category(&error)),
            Err(Category::PermissionDenied)
        );
        assert!(
            read_private(&directory.path().join("absent"), 32)
                .ignore_not_found()?
                .is_none()
        );

        let alias = directory.path().join("alias");
        symlink(&path, &alias)?;
        assert!(read_private(&alias, 32).is_err());
        fs::remove_file(&alias)?;
        fs::hard_link(&path, &alias)?;
        assert!(read_private(&path, 32).is_err());
        fs::remove_file(&alias)?;

        for mode in [0o640, 0o604, 0o4600] {
            fs::set_permissions(&path, fs::Permissions::from_mode(mode))?;
            assert!(read_private(&path, 32).is_err(), "mode {mode:o}");
        }
        Ok(())
    }

    #[test]
    fn test_only_a_block_device_has_a_device_size() -> Result {
        let refused = block_device_bytes(&File::open("/dev/null")?);
        assert_eq!(
            refused.map_err(|error| io_category(&error)),
            Err(Category::InvalidInput)
        );
        Ok(())
    }
}
