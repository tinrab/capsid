use std::{
    io::{self, Read, Write},
    os::{
        fd::{AsFd, BorrowedFd},
        unix::net::UnixStream,
    },
    path::PathBuf,
    thread,
    time::Duration,
};

use capsid_protocol::boot::{CONTAINER_CHANNEL, Platform, guest_socket, host_socket};
use capsid_relay::Handshake;
use rustix::{
    event::{self, PollFd, PollFlags, Timespec},
    io::Errno,
    net::{RecvFlags, recv},
};
use socket2::Socket;
use vsock::{VMADDR_CID_ANY, VMADDR_CID_HOST, VsockListener, VsockStream};

use crate::files::not_ready;

const REDIAL_DELAY: Duration = Duration::from_millis(10);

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
        match self {
            Self::Vsock => {
                let listener = VsockListener::bind_with_cid_port(VMADDR_CID_ANY, port)?;
                // Accepting polls first; a nonblocking listener keeps a lost
                // race with another acceptor from blocking the caller.
                listener.set_nonblocking(true)?;
                Ok(Listener::Vsock(listener))
            }
            Self::Unix(directory) => Ok(Listener::Unix(Line {
                switchboard: guest_socket(directory, port),
                waiting: None,
            })),
        }
    }

    // Opens a stream to the host that outlives the connection it begins on.
    pub fn open(&self, port: u32) -> io::Result<UnixStream> {
        let transport = self.clone();
        let connect = move || transport.connect(port)?.socket();
        capsid_relay::open(connect()?, connect)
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
    Unix(Line),
}

// When a listener stops waiting for a connection.
#[derive(Clone, Copy)]
pub enum Wait<'a> {
    Within(Duration),

    // Once this can be read.
    Until(BorrowedFd<'a>),
}

impl Wait<'_> {
    // Whether `socket` can be read before that.
    fn readable(self, socket: &impl AsFd) -> io::Result<bool> {
        let mut sockets = vec![PollFd::new(socket, PollFlags::IN)];
        let timeout = match self {
            Self::Within(timeout) => Some(
                Timespec::try_from(timeout)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
            ),
            Self::Until(end) => {
                sockets.push(PollFd::from_borrowed_fd(end, PollFlags::IN));
                None
            }
        };
        match event::poll(&mut sockets, timeout.as_ref()) {
            Ok(_) => Ok(sockets
                .first()
                .is_some_and(|socket| !socket.revents().is_empty())),
            Err(Errno::INTR) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }
}

impl Listener {
    pub fn accept(&mut self, wait: Wait<'_>) -> io::Result<Option<Stream>> {
        match self {
            Self::Vsock(listener) => {
                if !wait.readable(listener)? {
                    return Ok(None);
                }

                match listener.accept() {
                    Ok((stream, _)) => Ok(Some(Stream::Vsock(stream))),
                    Err(error) if not_ready(&error) => Ok(None),
                    Err(error) => Err(error),
                }
            }
            Self::Unix(line) => Ok(line.accept(wait)?.map(Stream::Unix)),
        }
    }
}

// How a guest without vsock listens: it dials the host's switchboard, and the
// host speaks first on the connection once it has a caller for it.
pub struct Line {
    switchboard: PathBuf,

    waiting: Option<UnixStream>,
}

impl Line {
    fn accept(&mut self, wait: Wait<'_>) -> io::Result<Option<UnixStream>> {
        let stream = match self.waiting.take() {
            Some(stream) => stream,
            None => UnixStream::connect(&self.switchboard)?,
        };
        if !wait.readable(&stream)? {
            self.waiting = Some(stream);
            return Ok(None);
        }

        let (_, received) = recv(&stream, &mut [0], RecvFlags::PEEK)?;
        if received == 0 {
            // The guest was saved, which cuts its connections, or nobody takes
            // it.
            thread::sleep(REDIAL_DELAY);
            return Ok(None);
        }
        Ok(Some(stream))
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
