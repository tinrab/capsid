use std::{
    fs::File,
    io::{self, Write as _},
    os::fd::{AsFd, AsRawFd as _, OwnedFd},
    path::PathBuf,
};

use rustix::{
    fs::{AtFlags, Mode, OFlags, fsync, openat, renameat, unlinkat},
    io::Errno,
    path::Arg,
};

use crate::{Error, Result};

pub const TEMPORARY_PREFIX: &str = ".tmp-";

pub fn write_atomic(directory: impl AsFd, name: &str, bytes: &[u8], mode: u32) -> Result<()> {
    let directory = directory.as_fd();
    let temporary = format!("{TEMPORARY_PREFIX}{}", uuid::Uuid::new_v4());
    let result = (|| -> Result<()> {
        let mut file = File::from(openat(
            directory,
            temporary.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(mode),
        )?);
        file.write_all(bytes)?;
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

pub fn nonblocking(fd: impl AsFd) -> Result<()> {
    let flags = rustix::fs::fcntl_getfl(&fd)?;
    rustix::fs::fcntl_setfl(&fd, flags | OFlags::NONBLOCK)?;
    Ok(())
}

// Creates the directory `name` under `parent`, keeping one that exists.
pub fn ensure_directory_at(parent: impl AsFd, name: impl Arg, mode: u32) -> Result<()> {
    match rustix::fs::mkdirat(parent, name, Mode::from_raw_mode(mode)) {
        Ok(()) | Err(Errno::EXIST) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

// Opens the directory `name` under `parent` without following a symlink.
pub fn directory_at(parent: impl AsFd, name: impl Arg) -> Result<OwnedFd> {
    Ok(openat(
        parent,
        name,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?)
}

// Opens the guest-root-only state directory `name` under `parent`, creating it
// if it is missing.
pub fn private_directory_at(parent: impl AsFd, name: impl Arg + Copy) -> Result<OwnedFd> {
    let parent = parent.as_fd();
    ensure_directory_at(parent, name, 0o700)?;
    let directory = directory_at(parent, name)?;
    require_private(&directory)?;
    Ok(directory)
}

pub fn require_private(directory: impl AsFd) -> Result<()> {
    let stat = rustix::fs::fstat(directory)?;
    if stat.st_uid != 0 || stat.st_mode & 0o077 != 0 {
        return Err(Error::Corrupt(
            "guest state directory must be private and owned by guest root",
        ));
    }
    Ok(())
}

// A path that names an open descriptor, for interfaces that take only paths.
pub fn fd_path(fd: impl AsFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", fd.as_fd().as_raw_fd()))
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

impl<T> IgnoreNotFound<T> for rustix::io::Result<T> {
    type Error = Errno;

    fn ignore_not_found(self) -> rustix::io::Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Errno::NOENT) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn test_atomic_writes_replace_the_file_and_leave_no_temporary() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let handle = File::open(directory.path())?;
        write_atomic(&handle, "record.json", b"first", 0o600)?;
        write_atomic(&handle, "record.json", b"second", 0o600)?;
        assert_eq!(fs::read(directory.path().join("record.json"))?, b"second");
        assert_eq!(fs::read_dir(directory.path())?.count(), 1);
        Ok(())
    }
}
