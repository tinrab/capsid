use std::{
    io,
    os::fd::{AsFd, AsRawFd as _},
    path::PathBuf,
};

use rustix::fs::{self, OFlags};

use crate::Result;

pub fn nonblocking(fd: impl AsFd) -> Result<()> {
    let flags = fs::fcntl_getfl(&fd)?;
    fs::fcntl_setfl(&fd, flags | OFlags::NONBLOCK)?;
    Ok(())
}

// Whether a call on a nonblocking descriptor may simply be made again.
pub fn not_ready(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
    )
}

// A path that names an open descriptor, for interfaces that take only paths.
pub fn fd_path(fd: impl AsFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", fd.as_fd().as_raw_fd()))
}
