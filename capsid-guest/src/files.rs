use std::{
    os::fd::{AsFd, AsRawFd as _},
    path::PathBuf,
};

use rustix::fs::OFlags;

use crate::Result;

pub fn nonblocking(fd: impl AsFd) -> Result<()> {
    let flags = rustix::fs::fcntl_getfl(&fd)?;
    rustix::fs::fcntl_setfl(&fd, flags | OFlags::NONBLOCK)?;
    Ok(())
}

// A path that names an open descriptor, for interfaces that take only paths.
pub fn fd_path(fd: impl AsFd) -> PathBuf {
    PathBuf::from(format!("/proc/self/fd/{}", fd.as_fd().as_raw_fd()))
}
