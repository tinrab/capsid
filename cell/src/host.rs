//! Host identity, durable files, retained output, and the guest transport boundary.

use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::{fs::OpenOptionsExt, net::UnixStream},
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use cell_protocol::{
    GUEST_PORT, GuestAction, GuestRequest, GuestResponse, GuestResult, VERSION, read_frame,
    write_frame,
};
use serde::{Serialize, de::DeserializeOwned};
use uuid::Uuid;

use crate::domain::{AttemptId, ProcessIdentity};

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
pub(crate) fn boot_time() -> io::Result<crate::restart::BootTime> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let millis = u64::try_from(now.tv_sec)
        .map_err(io::Error::other)?
        .saturating_mul(1000)
        .saturating_add(u64::try_from(now.tv_nsec).map_err(io::Error::other)? / 1_000_000);
    Ok(crate::restart::BootTime {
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
    pub(crate) fn shutdown(&self, direction: std::net::Shutdown) -> io::Result<()> {
        self.stream.shutdown(direction)
    }
    pub(crate) fn into_socket(self) -> socket2::Socket {
        std::os::fd::OwnedFd::from(self.stream).into()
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
mod tests {
    use super::*;
    use crate::logs::{LOG_CAPACITY, RetainedLog};

    #[test]
    fn termination_inspection_failure_does_not_certify_a_live_process_dead() -> io::Result<()> {
        const CHILD: &str = "CELL_TEST_TERMINATION_FD_LIMIT";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "host::tests::termination_inspection_failure_does_not_certify_a_live_process_dead",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()?;
            assert!(output.status.success(), "{output:?}");
            return Ok(());
        }
        // Only this isolated test process lowers its descriptor limit.
        let mut child = std::process::Command::new("sleep").arg("60").spawn()?;
        let result = (|| -> io::Result<()> {
            let identity = process_identity(child.id())?;
            let previous = rustix::process::getrlimit(rustix::process::Resource::Nofile);
            rustix::process::setrlimit(
                rustix::process::Resource::Nofile,
                rustix::process::Rlimit {
                    current: Some(64),
                    ..previous
                },
            )?;
            let mut descriptors = Vec::new();
            loop {
                match std::fs::File::open("/dev/null") {
                    Ok(fd) => descriptors.push(fd),
                    Err(error)
                        if error.raw_os_error()
                            == Some(rustix::io::Errno::MFILE.raw_os_error()) =>
                    {
                        break;
                    }
                    Err(error) => return Err(error),
                }
            }
            // pidfd_open takes the last free slot. Inspecting /proc must fail
            // with EMFILE, rather than report death or return success.
            drop(descriptors.pop());
            let termination = terminate_process(&identity);
            drop(descriptors);
            rustix::process::setrlimit(rustix::process::Resource::Nofile, previous)?;
            if termination.err().and_then(|error| error.raw_os_error())
                != Some(rustix::io::Errno::MFILE.raw_os_error())
                || !process_is_live(&identity)?
            {
                return Err(io::Error::other(
                    "inspection failure was not propagated for the live child",
                ));
            }
            Ok(())
        })();
        child.kill()?;
        child.wait()?;
        result
    }

    #[test]
    fn full_unix_socket_backlog_cannot_block_guest_rpc_setup() -> io::Result<()> {
        let temporary = tempfile::tempdir()?;
        let path = temporary.path().join("blocked.sock");
        let address = socket2::SockAddr::unix(&path)?;
        let listener = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
        listener.bind(&address)?;
        listener.listen(1)?;
        let mut connections = Vec::new();
        let mut full = false;
        for _ in 0..16 {
            let connection =
                socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
            connection.set_nonblocking(true)?;
            match connection.connect(&address) {
                Ok(()) => connections.push(connection),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    full = true;
                    break;
                }
                Err(error) => return Err(error),
            }
        }
        assert!(full, "test did not fill the listener backlog");
        let started = Instant::now();
        assert!(
            guest_request_timeout(
                &path,
                AttemptId::new(),
                "status",
                GuestAction::Status,
                Duration::from_millis(80)
            )
            .is_err()
        );
        assert!(started.elapsed() < Duration::from_millis(500));
        drop((listener, connections));
        Ok(())
    }

    #[test]
    fn retained_log_bounds_memory_and_reports_lost_history() -> io::Result<()> {
        let mut log = RetainedLog::default();
        log.append(0, &vec![1; LOG_CAPACITY + 7])?;
        assert_eq!(
            (log.start, log.end, log.bytes.len()),
            (7, LOG_CAPACITY as u64 + 7, LOG_CAPACITY)
        );
        assert!(matches!(
            log.chunk(0),
            GuestResult::Logs {
                offset: 7,
                truncated: true,
                ..
            }
        ));
        log.append(log.end + 100, b"gap")?;
        assert_eq!(log.bytes, b"gap");
        assert!(log.append(0, b"stale").is_err());
        Ok(())
    }

    #[test]
    fn partial_progress_does_not_extend_a_guest_operation_deadline() -> io::Result<()> {
        let (stream, mut peer) = UnixStream::pair()?;
        let writer = std::thread::spawn(move || {
            for _ in 0..10 {
                if peer.write_all(&[1]).is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(30));
            }
        });
        let started = Instant::now();
        let mut stream = DeadlineStream {
            stream,
            deadline: started + Duration::from_millis(80),
        };
        assert!(stream.read_exact(&mut [0; 10]).is_err());
        assert!(started.elapsed() < Duration::from_millis(250));
        drop(stream);
        writer
            .join()
            .map_err(|_| io::Error::other("peer writer panicked"))?;
        Ok(())
    }
}
