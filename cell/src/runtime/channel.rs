//! Port-addressed streams between the host and one attempt's guest agent.

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use cell_protocol::{
    GUEST_PORT, GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION,
    boot::{guest_socket, host_socket},
    read_frame, write_frame,
};
use serde::{Deserialize, Serialize};
use socket2::{Domain, SockAddr, Socket, Type};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    domain::AttemptId,
    runtime::{RuntimeConfig, docker},
    supervisor::{SupervisorConfig, runtime_dir},
};

/// `sun_path` holds 108 bytes, including the terminating NUL.
const MAX_SOCKET_PATH: usize = 108;
const MAX_ACKNOWLEDGEMENT: usize = 64;
const BACKLOG_RETRY: Duration = Duration::from_millis(10);
/// About three seconds of retries for async callers without their own deadline.
const BACKLOG_RETRIES: u32 = 300;

/// How the host reaches one attempt's guest agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Channel {
    /// Firecracker's Unix socket in front of guest vsock ports.
    Vsock {
        /// The VMM's host socket.
        socket: PathBuf,
    },
    /// A directory of Unix sockets shared with a container.
    Unix {
        /// The host side of the container's channel directory.
        directory: PathBuf,
    },
}

/// A Unix socket listener with a full backlog refuses a nonblocking connect
/// with EAGAIN instead of queueing it. A slow VMM can fall behind on accepts,
/// so callers retry within their own deadline.
fn busy(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::WouldBlock
}

impl Channel {
    /// The channel of a configured attempt.
    pub fn of(state: &Path, config: &SupervisorConfig) -> Self {
        match &config.runtime {
            RuntimeConfig::Firecracker(_) => Self::in_directory(&runtime_dir(state, config)),
            RuntimeConfig::Docker(_) => Self::Unix {
                directory: docker::channel_directory(state, config.instance),
            },
        }
    }

    /// The channel of a runtime directory.
    pub(crate) fn in_directory(directory: &Path) -> Self {
        Self::Vsock {
            socket: directory.join("vsock.sock"),
        }
    }

    /// Refuse a directory whose socket paths exceed the Unix limit, including
    /// the per-port listeners beside a VMM socket.
    pub(crate) fn check(&self) -> io::Result<()> {
        let longest = match self {
            Self::Vsock { .. } => self.listener(u32::from(u16::MAX)),
            Self::Unix { directory } => guest_socket(directory, u32::from(u16::MAX)),
        };
        let length = longest.as_os_str().len();
        if length >= MAX_SOCKET_PATH {
            return Err(io::Error::other(format!(
                "state directory makes guest channel socket paths too long: {length} bytes, \
                 limit {}; use a state directory {} bytes shorter",
                MAX_SOCKET_PATH - 1,
                length + 1 - MAX_SOCKET_PATH
            )));
        }
        Ok(())
    }

    /// The host socket a guest reaches when it connects to `port`.
    pub(crate) fn listener(&self, port: u32) -> PathBuf {
        match self {
            Self::Vsock { socket } => {
                let mut path = socket.clone().into_os_string();
                path.push(format!("_{port}"));
                path.into()
            }
            Self::Unix { directory } => host_socket(directory, port),
        }
    }

    /// Connect to one guest port with an absolute transport deadline.
    pub(crate) fn connect(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "guest request deadline expired",
            ));
        }
        let deadline = Instant::now() + timeout;
        let socket = match self {
            Self::Vsock { socket } => socket.clone(),
            Self::Unix { directory } => guest_socket(directory, port),
        };
        let address = SockAddr::unix(&socket)?;
        let connection = loop {
            let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
            let remaining = deadline.saturating_duration_since(Instant::now());
            match connection.connect_timeout(&address, remaining) {
                Ok(()) => break connection,
                Err(error) if busy(&error) && remaining > BACKLOG_RETRY => {
                    thread::sleep(BACKLOG_RETRY);
                }
                Err(error) => return Err(error),
            }
        };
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
        let mut acknowledgement = Vec::new();
        loop {
            let mut byte = [0];
            stream.read_exact(&mut byte)?;
            acknowledgement.push(byte[0]);
            if byte[0] == b'\n' {
                break;
            }
            if acknowledgement.len() > MAX_ACKNOWLEDGEMENT {
                return Err(io::Error::other("oversized vsock acknowledgement"));
            }
        }
        accepted(&acknowledgement)?;
        Ok(stream)
    }

    /// Connect to one guest port from async code.
    pub(crate) async fn connect_async(&self, port: u32) -> io::Result<tokio::net::UnixStream> {
        let socket = match self {
            Self::Vsock { socket } => socket,
            Self::Unix { directory } => {
                return tokio::net::UnixStream::connect(guest_socket(directory, port)).await;
            }
        };
        let mut retries = BACKLOG_RETRIES;
        let mut stream = loop {
            match tokio::net::UnixStream::connect(socket).await {
                Err(error) if busy(&error) && retries > 0 => {
                    retries -= 1;
                    tokio::time::sleep(BACKLOG_RETRY).await;
                }
                result => break result?,
            }
        };
        stream
            .write_all(format!("CONNECT {port}\n").as_bytes())
            .await?;
        let mut acknowledgement = Vec::new();
        loop {
            let byte = stream.read_u8().await?;
            acknowledgement.push(byte);
            if byte == b'\n' {
                break;
            }
            if acknowledgement.len() > MAX_ACKNOWLEDGEMENT {
                return Err(io::Error::other("oversized vsock acknowledgement"));
            }
        }
        accepted(&acknowledgement)?;
        Ok(stream)
    }

    /// Issue one bounded, attempt-scoped request to the guest agent.
    pub fn request(
        &self,
        attempt: AttemptId,
        id: &str,
        action: GuestAction,
    ) -> io::Result<GuestResult> {
        self.request_timeout(attempt, id, action, Duration::from_secs(2))
    }

    /// Issue a request bounded by a caller's remaining deadline.
    pub fn request_timeout(
        &self,
        attempt: AttemptId,
        id: &str,
        action: GuestAction,
        timeout: Duration,
    ) -> io::Result<GuestResult> {
        let mut stream = self.connect(GUEST_PORT, timeout)?;
        write_frame(
            &mut stream,
            &GuestRequest {
                version: VERSION,
                attempt_id: attempt.to_string(),
                request_id: id.to_owned(),
                action,
            },
        )?;
        let response: GuestResponse = read_frame(&mut stream)?;
        if response.version != VERSION || response.attempt_id != attempt.to_string() {
            return Err(io::Error::other(
                "guest response has the wrong version or boot identity",
            ));
        }
        response.result.validate_output()?;
        Ok(response.result)
    }
}

fn accepted(acknowledgement: &[u8]) -> io::Result<()> {
    if acknowledgement.starts_with(b"OK ") {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "vsock connection was not accepted",
        ))
    }
}

/// A guest stream whose reads and writes share one absolute deadline.
pub(crate) struct DeadlineStream {
    stream: UnixStream,
    deadline: Instant,
}

impl DeadlineStream {
    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            stream: self.stream.try_clone()?,
            deadline: self.deadline,
        })
    }

    pub(crate) fn shutdown(&self, direction: Shutdown) -> io::Result<()> {
        self.stream.shutdown(direction)
    }

    pub(crate) fn into_socket(self) -> Socket {
        OwnedFd::from(self.stream).into()
    }

    pub(crate) fn set_deadline(&mut self, deadline: Instant) {
        self.deadline = deadline;
    }

    fn remaining(&self) -> io::Result<Duration> {
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "guest operation deadline expired",
            ))
        } else {
            Ok(remaining)
        }
    }
}

impl Read for DeadlineStream {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(bytes)
    }
}

impl Write for DeadlineStream {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(bytes)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

#[cfg(test)]
mod tests;
