use std::{
    fs::{File, OpenOptions, TryLockError},
    io,
    ops::Deref,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

use capsid_core::files::private_directory;
use rustix::fs::OFlags;

use crate::{error::Result, layout::StateRoot};

// Holds an advisory lock on a file until it drops. A concurrent fork can keep a
// copy of the descriptor until exec, so drop unlocks explicitly instead of
// waiting for the last close.
#[derive(Debug)]
pub struct FileLock(File);

impl Deref for FileLock {
    type Target = File;

    fn deref(&self) -> &File {
        &self.0
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

pub fn try_lock_file(path: &Path) -> io::Result<Option<FileLock>> {
    let file = open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(FileLock(file))),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

pub fn try_lock_file_shared(path: &Path) -> io::Result<Option<FileLock>> {
    let file = open(path)?;
    match file.try_lock_shared() {
        Ok(()) => Ok(Some(FileLock(file))),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

// Waits for the lock; call it off the async runtime's worker threads.
pub fn lock_file(path: &Path) -> io::Result<FileLock> {
    let file = open(path)?;
    file.lock()?;
    Ok(FileLock(file))
}

// One process owns a node's state directory: the daemon, enrollment, or recovery.
pub fn lock_state(root: &StateRoot) -> Result<Option<FileLock>> {
    private_directory(root)?;
    Ok(try_lock_file(&root.daemon_lock())?)
}

fn open(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        // NONBLOCK keeps a planted FIFO from blocking the open.
        .custom_flags((OFlags::NOFOLLOW | OFlags::NONBLOCK).bits().cast_signed())
        .open(path)
}
