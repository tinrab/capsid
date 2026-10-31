//! Port-addressed streams between the agent and the host.

use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::{
            fs::PermissionsExt,
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    time::Duration,
};

use cell_protocol::boot::{CONTAINER_CHANNEL, Platform, guest_socket, host_socket};
use vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockListener, VsockStream};

/// How this agent reaches the host.
#[derive(Debug, Clone)]
pub(crate) enum Transport {
    /// Guest vsock ports.
    Vsock,
    /// Unix sockets in a directory shared with the host.
    Unix(PathBuf),
}

impl Transport {
    pub(crate) fn for_platform(platform: Platform) -> Self {
        match platform {
            Platform::Vm => Self::Vsock,
            Platform::Container => Self::Unix(PathBuf::from(CONTAINER_CHANNEL)),
        }
    }

    /// Accept host connections to `port`.
    pub(crate) fn listen(&self, port: u32) -> io::Result<Listener> {
        match self {
            Self::Vsock => Ok(Listener::Vsock(VsockListener::bind_with_cid_port(
                VMADDR_CID_ANY,
                port,
            )?)),
            Self::Unix(directory) => {
                let path = guest_socket(directory, port);
                remove_stale(&path)?;
                let listener = UnixListener::bind(&path)?;
                // The host connects as its own user; its private channel
                // directory, not the socket mode, keeps other host users out.
                fs::set_permissions(&path, fs::Permissions::from_mode(0o666))?;
                Ok(Listener::Unix(listener))
            }
        }
    }

    /// Connect to the host's `port`.
    pub(crate) fn connect(&self, port: u32) -> io::Result<Stream> {
        match self {
            Self::Vsock => Ok(Stream::Vsock(VsockStream::connect_with_cid_port(
                VMADDR_CID_HOST,
                port,
            )?)),
            Self::Unix(directory) => Ok(Stream::Unix(UnixStream::connect(host_socket(
                directory, port,
            ))?)),
        }
    }
}

fn remove_stale(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

pub(crate) enum Listener {
    Vsock(VsockListener),
    Unix(UnixListener),
}

impl Listener {
    pub(crate) fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match self {
            Self::Vsock(listener) => listener.set_nonblocking(nonblocking),
            Self::Unix(listener) => listener.set_nonblocking(nonblocking),
        }
    }

    pub(crate) fn accept(&self) -> io::Result<Stream> {
        match self {
            Self::Vsock(listener) => listener.accept().map(|(stream, _)| Stream::Vsock(stream)),
            Self::Unix(listener) => listener.accept().map(|(stream, _)| Stream::Unix(stream)),
        }
    }
}

pub(crate) enum Stream {
    Vsock(VsockStream),
    Unix(UnixStream),
}

impl Stream {
    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        match self {
            Self::Vsock(stream) => stream.try_clone().map(Self::Vsock),
            Self::Unix(stream) => stream.try_clone().map(Self::Unix),
        }
    }

    pub(crate) fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.shutdown(how),
            Self::Unix(stream) => stream.shutdown(how),
        }
    }

    pub(crate) fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.set_read_timeout(timeout),
            Self::Unix(stream) => stream.set_read_timeout(timeout),
        }
    }

    pub(crate) fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.set_write_timeout(timeout),
            Self::Unix(stream) => stream.set_write_timeout(timeout),
        }
    }

    pub(crate) fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.set_nonblocking(nonblocking),
            Self::Unix(stream) => stream.set_nonblocking(nonblocking),
        }
    }
}

impl AsFd for Stream {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Vsock(stream) => stream.as_fd(),
            Self::Unix(stream) => stream.as_fd(),
        }
    }
}

impl Read for Stream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        (&*self).read(bytes)
    }
}

impl Read for &Stream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        match self {
            Stream::Vsock(stream) => (&*stream).read(bytes),
            Stream::Unix(stream) => (&*stream).read(bytes),
        }
    }
}

impl Write for Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        (&*self).write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        (&*self).flush()
    }
}

impl Write for &Stream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Stream::Vsock(stream) => (&*stream).write(bytes),
            Stream::Unix(stream) => (&*stream).write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Stream::Vsock(stream) => (&*stream).flush(),
            Stream::Unix(stream) => (&*stream).flush(),
        }
    }
}

#[cfg(test)]
mod tests;
