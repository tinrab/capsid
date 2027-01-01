use std::{
    fs::{self, DirBuilder, File},
    io::{self, Read, Seek, SeekFrom},
    os::{
        fd::{AsFd, OwnedFd},
        unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt},
    },
    path::Path,
};

use rustix::{
    fs::{
        AtFlags, CWD, Mode, OFlags, fstat, fstatvfs, fsync, mkdirat, open, openat, renameat,
        unlinkat,
    },
    io::Errno,
    ioctl::{Opcode, Setter, ioctl, opcode},
    path::Arg,
    process,
};
use serde::{Deserialize, Serialize};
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

// `EXT4_IOC_RESIZE_FS`, which takes the new count of blocks.
const RESIZE_EXT4: Opcode = opcode::write::<u64>(b'f', 16);

const NOT_PRIVATE: &str = "a private file must be an owned bounded regular file with one link and no group or other access";

const PRIVATE_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::NONBLOCK);

const TEMPORARY_SUFFIX: &str = ".tmp";

// Replaces the file at `path` with what `write` produces, readable only by
// its owner, so a crash leaves either the old file or the new one.
pub fn atomic_write(
    path: &Path,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(Failure::new(
            Category::InvalidInput,
            format!("{} has no parent directory", path.display()),
        )
        .into_io());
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
        Some(_) => Err(Failure::new(
            Category::PermissionDenied,
            format!(
                "{} must be a private directory owned by this user; existing directories are never chmodded implicitly",
                path.display()
            ),
        )
        .into_io()),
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
        Err(Failure::new(
            Category::PermissionDenied,
            "directory must be private and owned by this user",
        )
        .into_io())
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

// Grows a mounted ext4 filesystem, on which `root` is open, over its device of
// `device_bytes`. One that fills its device stays as it is.
#[expect(
    unsafe_code,
    reason = "EXT4_IOC_RESIZE_FS has no safe wrapper in rustix or nix"
)]
pub fn grow_ext4(root: &File, device_bytes: u64) -> io::Result<()> {
    let blocks = device_bytes / fstatvfs(root)?.f_bsize;
    // SAFETY: the opcode reads one u64, which the setter holds for the call.
    unsafe { ioctl(root, Setter::<RESIZE_EXT4, u64>::new(blocks)) }?;
    Ok(())
}

// How much of a mounted filesystem is in use.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FilesystemUse {
    pub size_bytes: u64,

    pub used_bytes: u64,

    // What an ordinary user can still write.
    pub available_bytes: u64,

    pub inodes: u64,

    pub inodes_used: u64,
}

impl FilesystemUse {
    // Of the filesystem that `file` is on.
    pub fn of(file: &File) -> io::Result<Self> {
        let stat = fstatvfs(file)?;
        Ok(Self {
            size_bytes: stat.f_blocks.saturating_mul(stat.f_frsize),
            used_bytes: stat
                .f_blocks
                .saturating_sub(stat.f_bfree)
                .saturating_mul(stat.f_frsize),
            available_bytes: stat.f_bavail.saturating_mul(stat.f_frsize),
            inodes: stat.f_files,
            inodes_used: stat.f_files.saturating_sub(stat.f_ffree),
        })
    }

    // How full it is, by whichever runs out first.
    pub fn percent(&self) -> u64 {
        let of_bytes = percent(
            self.used_bytes,
            self.used_bytes.saturating_add(self.available_bytes),
        );
        of_bytes.max(percent(self.inodes_used, self.inodes))
    }
}

fn percent(used: u64, all: u64) -> u64 {
    (used.saturating_mul(100) / all.max(1)).min(100)
}

fn owned_privately(uid: u32, mode: u32) -> bool {
    uid == process::geteuid().as_raw() && mode & GROUP_AND_OTHER_BITS == 0
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::{PermissionsExt, symlink};

    use super::*;
    use crate::{io_category, testing::Result};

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
}
