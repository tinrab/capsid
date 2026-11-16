use std::{fs::File, io::Write as _, os::fd::AsFd};

use rustix::fs::{AtFlags, Mode, OFlags, fsync, openat, renameat, unlinkat};

use crate::Result;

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
