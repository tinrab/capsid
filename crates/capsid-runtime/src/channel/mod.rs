mod session;
mod switchboard;

use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use capsid_core::files;
use capsid_host::{NOBODY, StateRoot};
use capsid_model::{AttemptId, InstanceId, RuntimeMode};
use capsid_protocol::{
    GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, Versioned,
    boot::{guest_socket, host_socket},
    decode_frame, forwarding, ports, read_frame, read_frame_body,
    stream::RESUME_TIMEOUT,
    write_frame,
};
use rustix::process::geteuid;
use serde::{Deserialize, Serialize};
pub use session::attached;
use socket2::{Domain, SockAddr, Socket, Type};
pub use switchboard::Switchboard;

use crate::{Error, LaunchSpec, Result, RuntimeConfig, directory, firecracker::VSOCK_SOCKET};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// How soon a guest that is captured is asked again.
const CAPTURED_INTERVAL: Duration = Duration::from_millis(50);

// Request IDs the host uses for its own guest requests.
pub mod label {
    pub const MANAGEMENT_STOP: &str = "management-stop";

    pub const MANAGEMENT_HELLO: &str = "management-hello";

    pub const MANAGEMENT_ENABLE: &str = "management-enable";

    pub const STOP: &str = "stop";

    pub const STATUS: &str = "status";

    pub const ACTIVITY: &str = "activity";

    pub const VOLUME_USE: &str = "volume-use";

    pub const STOPPING: &str = "stopping";

    pub const DROP_CACHE: &str = "drop-cache";

    pub const STEP_CLOCK: &str = "step-clock";

    pub const FAULT_DISK: &str = "fault-disk";

    pub const WORKSPACE_CAPABILITIES: &str = "workspace-capabilities";

    pub const TRUST: &str = "trust";

    pub const MAIN_LAUNCH: &str = "main-launch";

    pub const LOGS: &str = "logs";

    pub const EXIT_ACK: &str = "exit-ack";

    pub const CONTINUE: &str = "continue";

    pub const VOLUME_MOUNTS: &str = "volume-mounts";

    pub const VOLUME_FREEZE: &str = "volume-freeze";

    pub const VOLUME_THAW: &str = "volume-thaw";

    pub const BUNDLE_STAGING: &str = "bundle-staging";

    pub const CHECKPOINT_BARRIER: &str = "checkpoint-barrier";

    pub const EXEC_READ: &str = "exec-read";

    pub const EXEC_SIGNAL: &str = "exec-signal";
}

const MAX_SOCKET_PATH: usize = 108;

const MAX_ACKNOWLEDGEMENT: usize = 64;

// An empty channel directory for a new attempt. A container can only read it.
pub(crate) fn reset_channel(state: &StateRoot, instance: InstanceId) -> Result<PathBuf> {
    let channel = state.instance(instance).channel();
    capsid_host::remove_tree(&channel)?;
    files::private_directory(&channel)?;
    Ok(channel)
}

// The user that owns the sockets which a guest or its VMM connects to.
pub fn guest_user(mode: RuntimeMode) -> u32 {
    match mode {
        RuntimeMode::Jailed => NOBODY,
        RuntimeMode::Confined => geteuid().as_raw(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Channel {
    Vsock { socket: PathBuf },

    // The agent and the host share `directory`, and a switchboard connects who
    // asks for the agent at `calls`.
    Unix { directory: PathBuf, calls: PathBuf },
}

impl Channel {
    pub fn of(state: &StateRoot, launch: &LaunchSpec<'_>) -> Self {
        let directory = directory(state, launch);
        match launch.runtime {
            RuntimeConfig::Firecracker(_) => Self::in_directory(&directory),
            RuntimeConfig::Gvisor(_) | RuntimeConfig::Docker(_) | RuntimeConfig::Host(_) => {
                Self::Unix {
                    directory,
                    calls: state.instance(launch.instance).calls(),
                }
            }
        }
    }

    fn in_directory(directory: &Path) -> Self {
        Self::Vsock {
            socket: directory.join(VSOCK_SOCKET),
        }
    }

    pub fn check(&self) -> Result<()> {
        let longest = match self {
            Self::Vsock { .. } => self.listener(u32::from(u16::MAX)),
            Self::Unix { directory, .. } => guest_socket(directory, u32::from(u16::MAX)),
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
            Self::Unix { directory, .. } => host_socket(directory, port),
        }
    }

    pub fn connect(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        if timeout.is_zero() {
            return Err(Error::timed_out("guest request deadline expired").into_io());
        }

        let deadline = Instant::now() + timeout;
        let connection = Socket::new(Domain::UNIX, Type::STREAM, None)?;
        let (Self::Vsock { socket } | Self::Unix { calls: socket, .. }) = self;
        connection.connect_timeout(&SockAddr::unix(socket)?, timeout)?;
        let mut stream = DeadlineStream {
            stream: connection.into(),
            deadline,
        };
        if matches!(self, Self::Unix { .. }) {
            stream.stream.set_read_timeout(Some(stream.remaining()?))?;
            stream.stream = switchboard::call(&stream.stream, port).map_err(expired)?;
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

    // Opens a stream that outlives the connection it begins on, which a capture
    // of the guest cuts.
    pub fn open(&self, port: u32, timeout: Duration) -> io::Result<DeadlineStream> {
        let connection = self.connect(port, timeout)?;
        let deadline = connection.deadline;
        let channel = self.clone();
        let stream = capsid_relay::open(connection.into_socket(), move || {
            Ok(channel.connect(port, RESUME_TIMEOUT)?.into_socket())
        })?;
        Ok(DeadlineStream { stream, deadline })
    }

    // Opens the guest's forwarding port and completes the handshake; payload
    // bytes may follow at once.
    pub fn forward(&self, request: &forwarding::Request) -> Result<UnixStream> {
        let mut guest = self.open(ports::FORWARDING, forwarding::GUEST_TIMEOUT)?;
        write_frame(&mut guest, request)?;
        let response: forwarding::Response = read_frame(&mut guest)?;
        response.verify(request.attempt)?;
        Ok(guest.detach()?)
    }

    pub fn request(
        &self,
        attempt: AttemptId,
        id: &str,
        action: GuestAction,
    ) -> Result<GuestResult> {
        self.request_timeout(attempt, id, action, REQUEST_TIMEOUT)
    }

    // The same for a request that someone waits for. A guest that is captured
    // meanwhile is busy, or its connection is cut; asked again under the same ID,
    // the request still runs once.
    pub fn request_patiently(
        &self,
        attempt: AttemptId,
        id: &str,
        action: &GuestAction,
    ) -> Result<GuestResult> {
        let deadline = Instant::now() + forwarding::GUEST_TIMEOUT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            let result = self.request_timeout(attempt, id, action.clone(), left);
            let captured = match &result {
                Ok(_) => false,
                Err(Error::Io(error)) => was_cut(error),
                Err(error) => error.is_busy(),
            };
            if !captured || left <= CAPTURED_INTERVAL {
                return result;
            }

            thread::sleep(CAPTURED_INTERVAL);
        }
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
                "the guest agent speaks guest protocol {version} and this host speaks {VERSION}; build the guest assets with this release"
            )));
        }

        let response: GuestResponse = decode_frame(&body)?;
        if response.attempt_id != attempt {
            return Err(Error::internal(
                "guest response has the wrong boot identity",
            ));
        }

        response.result.validate()?;
        match response.result {
            GuestResult::Error { category, message } => Err(Error::failure(category, message)),
            result => Ok(result),
        }
    }
}

// Whether a request lost its connection, which a guest that runs on after a
// capture cuts.
pub fn was_cut(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe | io::ErrorKind::UnexpectedEof
    )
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
    stream: UnixStream,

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

    fn into_socket(self) -> Socket {
        OwnedFd::from(self.stream).into()
    }

    // Returns the stream without its deadline, for an event loop.
    pub fn detach(self) -> io::Result<UnixStream> {
        self.stream.set_read_timeout(None)?;
        self.stream.set_write_timeout(None)?;
        self.stream.set_nonblocking(true)?;
        Ok(self.stream)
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
