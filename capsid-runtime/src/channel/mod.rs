mod streams;

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    num::NonZeroU16,
    os::{
        self,
        fd::{AsRawFd as _, OwnedFd},
    },
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use capsid_host::{StateRoot, net};
use capsid_model::AttemptId;
use capsid_protocol::{
    GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, Versioned,
    boot::{guest_socket, host_socket},
    decode_frame, forwarding, ports, read_frame_body, write_frame,
};
use rustix::fs::{self, Mode, OFlags};
use serde::{Deserialize, Serialize};
use socket2::{Domain, SockAddr, Socket, Type};
pub use streams::{CopyOpening, attached};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

use crate::{Error, LaunchSpec, Result, RuntimeConfig, directory, firecracker::VSOCK_SOCKET};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// Request IDs the host uses for its own guest requests.
pub mod label {
    pub const MANAGEMENT_STOP: &str = "management-stop";

    pub const MANAGEMENT_HELLO: &str = "management-hello";

    pub const MANAGEMENT_ENABLE: &str = "management-enable";

    pub const STOP: &str = "stop";

    pub const STATUS: &str = "status";

    pub const ACTIVITY: &str = "activity";

    pub const WORKSPACE_CAPABILITIES: &str = "workspace-capabilities";

    pub const MAIN_LAUNCH: &str = "main-launch";

    pub const LOGS: &str = "logs";

    pub const EXIT_ACK: &str = "exit-ack";

    pub const CONTINUE: &str = "continue";

    pub const VOLUME_MOUNTS: &str = "volume-mounts";

    pub const VOLUME_FREEZE: &str = "volume-freeze";

    pub const VOLUME_THAW: &str = "volume-thaw";

    pub const BUNDLE_STAGING: &str = "bundle-staging";

    pub const CHECKPOINT_BARRIER: &str = "checkpoint-barrier";

    pub const EXEC_STATUS: &str = "exec-status";
}

const MAX_SOCKET_PATH: usize = 108;

const MAX_ACKNOWLEDGEMENT: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Channel {
    Vsock { socket: PathBuf },

    Unix { directory: PathBuf },
}

impl Channel {
    pub fn of(state: &StateRoot, launch: &LaunchSpec<'_>) -> Self {
        let directory = directory(state, launch);
        match launch.runtime {
            RuntimeConfig::Firecracker(_) => Self::in_directory(&directory),
            RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => {
                Self::Unix { directory }
            }
        }
    }

    pub fn in_directory(directory: &Path) -> Self {
        Self::Vsock {
            socket: directory.join(VSOCK_SOCKET),
        }
    }

    pub fn check(&self) -> Result<()> {
        let longest = match self {
            Self::Vsock { .. } => self.listener(u32::from(u16::MAX)),
            Self::Unix { directory } => guest_socket(directory, u32::from(u16::MAX)),
        };
        let length = longest.as_os_str().len();
        if length >= MAX_SOCKET_PATH {
            return Err(Error::internal(format!(
                "state directory makes guest channel socket paths too long: {length} bytes, \
                 limit {}; use a state directory {} bytes shorter",
                MAX_SOCKET_PATH - 1,
                length + 1 - MAX_SOCKET_PATH
            )));
        }
        Ok(())
    }

    pub fn listener(&self, port: u32) -> PathBuf {
        match self {
            Self::Vsock { socket } => {
                let mut path = socket.clone().into_os_string();
                path.push(format!("_{port}"));
                path.into()
            }
            Self::Unix { directory } => host_socket(directory, port),
        }
    }

    pub fn connect(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        if timeout.is_zero() {
            return Err(Error::timed_out("guest request deadline expired").into_io());
        }

        let deadline = Instant::now() + timeout;
        let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        match self {
            Self::Vsock { socket } => {
                connection.connect_timeout(&SockAddr::unix(socket)?, timeout)?;
            }
            Self::Unix { directory } => {
                let socket = GuestSocket::open(&guest_socket(directory, port))?;
                connection.connect_timeout(&SockAddr::unix(socket.path())?, timeout)?;
            }
        }

        let mut stream = DeadlineStream {
            stream: connection.into(),
            deadline,
        };
        if matches!(self, Self::Unix { .. }) {
            return Ok(stream);
        }

        // Firecracker parses this nonblocking socket without retaining a partial
        // command. Formatting directly into the stream can emit separate writes.
        stream.write_all(format!("CONNECT {port}\n").as_bytes())?;
        let mut acknowledgement = Acknowledgement::default();
        let mut byte = [0];
        loop {
            stream.read_exact(&mut byte)?;
            if acknowledgement.push(byte[0])? {
                return Ok(stream);
            }
        }
    }

    pub(crate) async fn connect_async(&self, port: u32) -> io::Result<UnixStream> {
        let socket = match self {
            Self::Vsock { socket } => socket,
            Self::Unix { directory } => {
                let socket = GuestSocket::open(&guest_socket(directory, port))?;
                return UnixStream::connect(socket.path()).await;
            }
        };
        let mut stream = UnixStream::connect(socket).await?;
        stream
            .write_all(format!("CONNECT {port}\n").as_bytes())
            .await?;
        let mut acknowledgement = Acknowledgement::default();
        loop {
            if acknowledgement.push(stream.read_u8().await?)? {
                return Ok(stream);
            }
        }
    }

    // Opens the guest's forwarding port for `port` and completes the handshake;
    // payload bytes may follow at once.
    pub async fn connect_forwarding(
        &self,
        attempt: AttemptId,
        port: NonZeroU16,
    ) -> Result<UnixStream> {
        capsid_host::with_deadline(
            forwarding::CONNECT_TIMEOUT,
            "guest forwarding handshake",
            async {
                let mut guest = self.connect_async(ports::FORWARDING).await?;
                net::write_frame(&mut guest, &forwarding::Request::new(attempt, port)).await?;
                let response: forwarding::Response = net::read_frame(&mut guest).await?;
                response.verify(attempt)?;
                Ok(guest)
            },
        )
        .await?
    }

    pub fn request(
        &self,
        attempt: AttemptId,
        id: &str,
        action: GuestAction,
    ) -> Result<GuestResult> {
        self.request_timeout(attempt, id, action, REQUEST_TIMEOUT)
    }

    pub fn request_timeout(
        &self,
        attempt: AttemptId,
        id: &str,
        action: GuestAction,
        timeout: Duration,
    ) -> Result<GuestResult> {
        let mut stream = self.connect(ports::GUEST, timeout)?;
        write_frame(
            &mut stream,
            &GuestRequest {
                version: VERSION,
                attempt_id: attempt,
                request_id: id.to_owned(),
                action,
            },
        )?;
        let body = read_frame_body(&mut stream)?;
        let Versioned { version } = decode_frame(&body)?;
        if version != VERSION {
            return Err(Error::conflict(format!(
                "the guest agent speaks guest protocol {version} and this host speaks {VERSION}; rebuild the guest image or prepared runtime with this build"
            )));
        }

        let response: GuestResponse = decode_frame(&body)?;
        if response.attempt_id != attempt {
            return Err(Error::internal(
                "guest response has the wrong boot identity",
            ));
        }

        response.result.validate()?;
        Ok(response.result)
    }
}

// A guest can put a link to any socket of the host in its channel. This holds
// the file itself, and a link that was opened this way takes no connection.
struct GuestSocket(OwnedFd);

impl GuestSocket {
    fn open(path: &Path) -> io::Result<Self> {
        let flags = OFlags::PATH | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        Ok(Self(fs::open(path, flags, Mode::empty())?))
    }

    fn path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.0.as_raw_fd()))
    }
}

// Firecracker's reply to `CONNECT`, read one byte at a time so that no
// payload byte after it is consumed.
#[derive(Default)]
struct Acknowledgement(Vec<u8>);

impl Acknowledgement {
    // Returns true once the line is complete and accepted.
    fn push(&mut self, byte: u8) -> io::Result<bool> {
        self.0.push(byte);
        if byte == b'\n' {
            if !self.0.starts_with(b"OK ") {
                // The builder poll retries a refused connection while the guest starts.
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionRefused,
                    Error::internal("vsock connection was not accepted"),
                ));
            }
            return Ok(true);
        }

        if self.0.len() > MAX_ACKNOWLEDGEMENT {
            return Err(Error::invalid("oversized vsock acknowledgement").into_io());
        }
        Ok(false)
    }
}

pub struct DeadlineStream {
    stream: os::unix::net::UnixStream,
    deadline: Instant,
}

impl DeadlineStream {
    pub fn try_clone(&self) -> Result<Self> {
        Ok(Self {
            stream: self.stream.try_clone()?,
            deadline: self.deadline,
        })
    }

    pub fn shutdown(&self, direction: Shutdown) -> io::Result<()> {
        self.stream.shutdown(direction)
    }

    pub fn into_socket(self) -> Socket {
        OwnedFd::from(self.stream).into()
    }

    pub fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(deadline_expired())
        } else {
            Ok(remaining)
        }
    }
}

fn deadline_expired() -> io::Error {
    Error::timed_out("guest operation deadline expired").into_io()
}

fn expired(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        deadline_expired()
    } else {
        error
    }
}

impl Read for DeadlineStream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(bytes).map_err(expired)
    }
}

impl Write for DeadlineStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(bytes).map_err(expired)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

#[cfg(test)]
mod tests;
