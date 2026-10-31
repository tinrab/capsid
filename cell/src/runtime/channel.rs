//! Port-addressed streams between the host and one attempt's guest agent.

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use cell_protocol::{
    GUEST_PORT, GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, read_frame,
    write_frame,
};
use serde::{Deserialize, Serialize};
use socket2::{Domain, SockAddr, Socket, Type};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    domain::AttemptId,
    supervisor::{SupervisorConfig, runtime_dir},
};

const MAX_SOCKET_PATH: usize = 104;
const MAX_ACKNOWLEDGEMENT: usize = 64;

/// How the host reaches one attempt's guest agent.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Channel {
    /// Firecracker's Unix socket in front of guest vsock ports.
    Vsock {
        /// The VMM's host socket.
        socket: PathBuf,
    },
}

impl Channel {
    /// The channel of a configured attempt.
    pub fn of(state: &Path, config: &SupervisorConfig) -> Self {
        Self::in_directory(&runtime_dir(state, config))
    }

    /// The channel of a runtime directory.
    pub(crate) fn in_directory(directory: &Path) -> Self {
        Self::Vsock {
            socket: directory.join("vsock.sock"),
        }
    }

    /// Refuse a directory whose socket paths exceed the Unix limit.
    pub(crate) fn check(&self) -> io::Result<()> {
        let Self::Vsock { socket } = self;
        if socket.as_os_str().len() >= MAX_SOCKET_PATH {
            return Err(io::Error::other(
                "state directory makes guest channel socket paths too long",
            ));
        }
        Ok(())
    }

    /// The host socket a guest reaches when it connects to `port`.
    pub(crate) fn listener(&self, port: u32) -> PathBuf {
        let Self::Vsock { socket } = self;
        let mut path = socket.clone().into_os_string();
        path.push(format!("_{port}"));
        path.into()
    }

    /// Connect to one guest port with an absolute transport deadline.
    pub(crate) fn connect(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        let Self::Vsock { socket } = self;
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "guest request deadline expired",
            ));
        }
        let deadline = Instant::now() + timeout;
        let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        connection.connect_timeout(&SockAddr::unix(socket)?, timeout)?;
        let mut stream = DeadlineStream {
            stream: connection.into(),
            deadline,
        };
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
        let Self::Vsock { socket } = self;
        let mut stream = tokio::net::UnixStream::connect(socket).await?;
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
