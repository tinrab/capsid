mod streams;

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    num::NonZeroU16,
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use cell_protocol::{
    GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION,
    boot::{guest_socket, host_socket},
    forwarding, ports, read_frame, write_frame,
};
use serde::{Deserialize, Serialize};
use socket2::{Domain, SockAddr, Socket, Type};
pub(crate) use streams::{CopyOpening, attached};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::{
    domain::AttemptId,
    error::{Error, Result},
    host, net,
    runtime::{RuntimeConfig, docker},
    supervisor::{SupervisorConfig, runtime_dir},
};

// Request IDs the host uses for its own guest requests.
pub(crate) mod label {
    pub(crate) const MANAGEMENT_STOP: &str = "management-stop";

    pub(crate) const MANAGEMENT_HELLO: &str = "management-hello";

    pub(crate) const MANAGEMENT_ENABLE: &str = "management-enable";

    pub(crate) const STOP: &str = "stop";

    pub(crate) const STATUS: &str = "status";

    pub(crate) const WORKSPACE_CAPABILITIES: &str = "workspace-capabilities";

    pub(crate) const MAIN_LAUNCH: &str = "main-launch";

    pub(crate) const LOGS: &str = "logs";

    pub(crate) const EXIT_ACK: &str = "exit-ack";

    pub(crate) const VOLUME_MOUNTS: &str = "volume-mounts";

    pub(crate) const CHECKPOINT_BARRIER: &str = "checkpoint-barrier";

    pub(crate) const EXEC_STATUS: &str = "exec-status";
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
    pub fn of(state: &Path, config: &SupervisorConfig) -> Self {
        match &config.runtime {
            RuntimeConfig::Firecracker(_) => Self::in_directory(&runtime_dir(state, config)),
            RuntimeConfig::Docker(_) => Self::Unix {
                directory: docker::channel_directory(state, config.instance),
            },
        }
    }

    pub(crate) fn in_directory(directory: &Path) -> Self {
        Self::Vsock {
            socket: directory.join("vsock.sock"),
        }
    }

    pub(crate) fn check(&self) -> Result<()> {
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

    pub(crate) fn connect(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "guest request deadline expired",
            ));
        }

        let deadline = Instant::now() + timeout;
        let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        let socket = match self {
            Self::Vsock { socket } => socket.clone(),
            Self::Unix { directory } => guest_socket(directory, port),
        };
        connection.connect_timeout(&SockAddr::unix(&socket)?, timeout)?;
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
                return Err(oversized_acknowledgement());
            }
        }

        accepted(&acknowledgement)?;
        Ok(stream)
    }

    pub(crate) async fn connect_async(&self, port: u32) -> io::Result<tokio::net::UnixStream> {
        let socket = match self {
            Self::Vsock { socket } => socket,
            Self::Unix { directory } => {
                return tokio::net::UnixStream::connect(guest_socket(directory, port)).await;
            }
        };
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
                return Err(oversized_acknowledgement());
            }
        }

        accepted(&acknowledgement)?;
        Ok(stream)
    }

    // Opens the guest's forwarding port for `port` and completes the handshake;
    // payload bytes may follow at once.
    pub(crate) async fn connect_forwarding(
        &self,
        attempt: AttemptId,
        port: NonZeroU16,
    ) -> Result<tokio::net::UnixStream> {
        let attempt = attempt.to_string();
        host::with_deadline(
            forwarding::CONNECT_TIMEOUT,
            "guest forwarding handshake",
            async {
                let mut guest = self.connect_async(ports::FORWARDING).await?;
                net::write_frame(&mut guest, &forwarding::Request::new(attempt.clone(), port))
                    .await?;
                let response: forwarding::Response = net::read_frame(&mut guest).await?;
                response.verify(&attempt)?;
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
        self.request_timeout(attempt, id, action, Duration::from_secs(2))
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
                attempt_id: attempt.to_string(),
                request_id: id.to_owned(),
                action,
            },
        )?;
        let response: GuestResponse = read_frame(&mut stream)?;
        if response.version != VERSION || response.attempt_id != attempt.to_string() {
            return Err(Error::internal(
                "guest response has the wrong version or boot identity",
            ));
        }

        response.result.validate()?;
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

fn oversized_acknowledgement() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "oversized vsock acknowledgement",
    )
}

pub(crate) struct DeadlineStream {
    stream: UnixStream,
    deadline: Instant,
}

impl DeadlineStream {
    pub(crate) fn try_clone(&self) -> Result<Self> {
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
            Err(deadline_expired())
        } else {
            Ok(remaining)
        }
    }
}

fn deadline_expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "guest operation deadline expired")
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
