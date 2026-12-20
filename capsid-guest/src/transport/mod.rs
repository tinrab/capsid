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
    path::PathBuf,
    thread,
    time::Duration,
};

use capsid_core::IgnoreNotFound;
use capsid_protocol::boot::{
    CONTAINER_CHANNEL, Platform, RELISTEN_FILE, guest_socket, host_socket,
};
use capsid_relay::Handshake;
use rustix::{
    event::{self, PollFd, PollFlags, Timespec},
    io::Errno,
};
use socket2::Socket;
use vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockListener, VsockStream};

const RELISTEN_POLL_INTERVAL: Duration = Duration::from_millis(5);

#[derive(Debug, Clone)]
pub enum Transport {
    Vsock,

    Unix(PathBuf),
}

impl Transport {
    pub fn for_platform(platform: Platform) -> Self {
        match platform {
            Platform::Vm => Self::Vsock,
            Platform::Container | Platform::Gvisor | Platform::Host => {
                Self::Unix(PathBuf::from(CONTAINER_CHANNEL))
            }
        }
    }

    pub fn listen(&self, port: u32) -> io::Result<Listener> {
        let listener = match self {
            Self::Vsock => {
                Listener::Vsock(VsockListener::bind_with_cid_port(VMADDR_CID_ANY, port)?)
            }
            Self::Unix(directory) => {
                let path = guest_socket(directory, port);
                fs::remove_file(&path).ignore_not_found()?;
                let listener = UnixListener::bind(&path)?;
                // The host connects as its own user; its private channel
                // directory, not the socket mode, keeps other host users out.
                fs::set_permissions(&path, fs::Permissions::from_mode(0o666))?;
                Listener::Unix(listener)
            }
        };
        // Accepting polls first; a nonblocking listener keeps a lost race
        // with another acceptor from blocking the caller.
        listener.set_nonblocking()?;
        Ok(listener)
    }

    // Gives up a listener while the host saves the guest, and returns another one
    // afterwards, in the source as well as in a copy. gVisor can't save a socket
    // that is bound in a directory of the host.
    pub fn relisten(&self, listener: Listener, port: u32) -> io::Result<Listener> {
        let Self::Unix(directory) = self else {
            return Ok(listener);
        };
        let ready = directory.join(RELISTEN_FILE);
        drop(listener);
        fs::remove_file(guest_socket(directory, port)).ignore_not_found()?;
        while !ready.try_exists()? {
            thread::sleep(RELISTEN_POLL_INTERVAL);
        }

        fs::remove_file(&ready)?;
        self.listen(port)
    }

    // Opens a stream to the host that outlives the connection it begins on.
    pub fn open(&self, port: u32) -> io::Result<UnixStream> {
        let transport = self.clone();
        let connect = move || transport.connect(port)?.socket();
        capsid_relay::open(connect()?, connect)
    }

    // Whether a stream goes on after the host has saved the guest. gVisor can't
    // save one at all.
    pub fn outlives_capture(&self) -> bool {
        matches!(self, Self::Vsock)
    }

    fn connect(&self, port: u32) -> io::Result<Stream> {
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

pub enum Listener {
    Vsock(VsockListener),
    Unix(UnixListener),
}

impl Listener {
    fn set_nonblocking(&self) -> io::Result<()> {
        match self {
            Self::Vsock(listener) => listener.set_nonblocking(true),
            Self::Unix(listener) => listener.set_nonblocking(true),
        }
    }

    pub fn accept_within(&self, timeout: Duration) -> io::Result<Option<Stream>> {
        let mut descriptor = [PollFd::new(self, PollFlags::IN)];
        let timeout = Timespec::try_from(timeout)
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        match event::poll(&mut descriptor, Some(&timeout)) {
            Ok(0) | Err(Errno::INTR) => return Ok(None),
            Ok(_) => {}
            Err(error) => return Err(error.into()),
        }

        let accepted = match self {
            Self::Vsock(listener) => listener.accept().map(|(stream, _)| Stream::Vsock(stream)),
            Self::Unix(listener) => listener.accept().map(|(stream, _)| Stream::Unix(stream)),
        };
        match accepted {
            Ok(stream) => Ok(Some(stream)),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

impl AsFd for Listener {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Vsock(listener) => listener.as_fd(),
            Self::Unix(listener) => listener.as_fd(),
        }
    }
}

pub enum Stream {
    Vsock(VsockStream),
    Unix(UnixStream),
}

impl Stream {
    pub fn is_host(&self) -> io::Result<bool> {
        match self {
            Self::Vsock(stream) => Ok(stream.peer_addr()?.cid() == VMADDR_CID_HOST),
            Self::Unix(_) => Ok(true),
        }
    }

    pub fn handshake(&self) -> io::Result<Handshake> {
        Ok(Handshake::new(self.socket()?))
    }

    pub(crate) fn socket(&self) -> io::Result<Socket> {
        Ok(self.as_fd().try_clone_to_owned()?.into())
    }

    pub fn try_clone(&self) -> io::Result<Self> {
        match self {
            Self::Vsock(stream) => stream.try_clone().map(Self::Vsock),
            Self::Unix(stream) => stream.try_clone().map(Self::Unix),
        }
    }

    pub fn shutdown(&self, how: Shutdown) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.shutdown(how),
            Self::Unix(stream) => stream.shutdown(how),
        }
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.set_read_timeout(timeout),
            Self::Unix(stream) => stream.set_read_timeout(timeout),
        }
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
        match self {
            Self::Vsock(stream) => stream.set_write_timeout(timeout),
            Self::Unix(stream) => stream.set_write_timeout(timeout),
        }
    }

    pub fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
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
