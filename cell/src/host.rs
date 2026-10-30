//! Host identity, durable files, retained output, and the guest transport boundary.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    net::Shutdown,
    os::{
        fd::OwnedFd,
        unix::{fs::OpenOptionsExt, net::UnixStream},
    },
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use cell_protocol::{
    GUEST_PORT, GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, read_frame,
    write_frame,
};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::{
    domain::{AttemptId, ProcessIdentity},
    restart::BootTime,
};

/// Replace one small owned state file durably. Each file has one logical writer.
pub fn atomic_json(path: &Path, value: &impl Serialize) -> io::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| io::Error::other("state file has no parent"))?;
    let temporary = parent.join(format!(".{}.tmp", Uuid::new_v4()));
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        serde_json::to_writer(&mut file, value).map_err(io::Error::other)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temporary, path)?;
        File::open(parent)?.sync_all()
    })();
    if result.is_err() {
        let _ = fs::remove_file(temporary);
    }
    result
}

/// Read a bounded supervisor-owned state file.
pub fn read_json<T: DeserializeOwned>(path: &Path) -> io::Result<T> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(512 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 512 * 1024 {
        return Err(io::Error::other("state file exceeds 512 KiB"));
    }
    serde_json::from_slice(&bytes).map_err(io::Error::other)
}

/// Kernel boot identity, independent of daemon process lifetime.
pub fn boot_id() -> io::Result<String> {
    Ok(fs::read_to_string("/proc/sys/kernel/random/boot_id")?
        .trim()
        .to_owned())
}

/// Observe a live process's PID and start time, rejecting zombies and reused PIDs.
pub fn process_identity(pid: u32) -> io::Result<ProcessIdentity> {
    inspect_process(pid)?.ok_or_else(|| io::Error::other("process is no longer live"))
}

pub(crate) fn inspect_process(pid: u32) -> io::Result<Option<ProcessIdentity>> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = text
        .rsplit_once(')')
        .ok_or_else(|| io::Error::other("invalid /proc stat"))?
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    if matches!(fields.first(), Some(&"Z" | &"X")) {
        return Ok(None);
    }
    let start_ticks = fields
        .get(19)
        .ok_or_else(|| io::Error::other("missing process start time"))?
        .parse()
        .map_err(io::Error::other)?;
    Ok(Some(ProcessIdentity { pid, start_ticks }))
}

/// Prove process liveness without interpreting an inspection error as death.
/// Missing PIDs, zombies, and reused PIDs are confirmed absent identities.
pub(crate) fn process_is_live(identity: &ProcessIdentity) -> io::Result<bool> {
    match inspect_process(identity.pid) {
        Ok(actual) => Ok(actual.as_ref() == Some(identity)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn detach_supervisor_session() -> io::Result<()> {
    // An orphaned process group with a stopped VMM receives kernel SIGHUP.
    // A separate session keeps daemon death from signalling its supervisor.
    rustix::process::setsid()?;
    Ok(())
}

/// Kill a specific observed process through a pidfd, closing the PID-reuse race.
pub fn terminate_process(identity: &ProcessIdentity) -> io::Result<()> {
    let pid = i32::try_from(identity.pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| io::Error::other("invalid process identity"))?;
    let fd = match rustix::process::pidfd_open(pid, rustix::process::PidfdFlags::empty()) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::SRCH) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if process_is_live(identity)? {
        rustix::process::pidfd_send_signal(&fd, rustix::process::Signal::KILL)?;
    }
    Ok(())
}

/// Wall-clock milliseconds used only to persist a requested stop deadline.
pub fn unix_millis() -> io::Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_millis(),
    )
    .map_err(io::Error::other)
}

/// Boot-relative monotonic milliseconds for persistent restart deadlines.
pub(crate) fn boot_time() -> io::Result<BootTime> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let millis = u64::try_from(now.tv_sec)
        .map_err(io::Error::other)?
        .saturating_mul(1000)
        .saturating_add(u64::try_from(now.tv_nsec).map_err(io::Error::other)? / 1_000_000);
    Ok(BootTime {
        boot_id: boot_id()?,
        millis,
    })
}

/// Issue one bounded, attempt-scoped request over Firecracker's guest socket.
pub fn guest_request(
    socket: &Path,
    attempt: AttemptId,
    id: &str,
    action: GuestAction,
) -> io::Result<GuestResult> {
    guest_request_timeout(socket, attempt, id, action, Duration::from_secs(2))
}

/// Issue a request bounded by a supervisor's remaining lifecycle deadline.
pub fn guest_request_timeout(
    socket: &Path,
    attempt: AttemptId,
    id: &str,
    action: GuestAction,
    timeout: Duration,
) -> io::Result<GuestResult> {
    let mut stream = connect_vsock(socket, GUEST_PORT, timeout)?;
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

/// Connect to one guest control port with an absolute transport deadline.
pub(crate) fn connect_vsock(
    socket: &Path,
    port: u32,
    timeout: Duration,
) -> io::Result<DeadlineStream> {
    if timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "guest request deadline expired",
        ));
    }
    let deadline = Instant::now() + timeout;
    let connection = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
    connection.connect_timeout(&socket2::SockAddr::unix(socket)?, timeout)?;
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
        if acknowledgement.len() > 64 {
            return Err(io::Error::other("oversized vsock acknowledgement"));
        }
    }
    if !acknowledgement.starts_with(b"OK ") {
        return Err(io::Error::new(
            io::ErrorKind::ConnectionRefused,
            "vsock connection was not accepted",
        ));
    }
    Ok(stream)
}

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
    pub(crate) fn into_socket(self) -> socket2::Socket {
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
