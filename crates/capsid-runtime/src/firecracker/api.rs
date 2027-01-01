use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

use capsid_core::{
    named_enum,
    units::{KIB, SECOND_MS, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    firecracker::volume_drive,
};

const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);

const MAX_RESPONSE_BYTES: u64 = 64 * KIB;

const MAX_RESPONSE_BODY_BYTES: usize = bytes_usize(32 * KIB);

// Firecracker spells its states in PascalCase.
named_enum! {
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    pub enum VmState {
        Paused = "Paused",
        Resumed = "Resumed",
    }
}

#[derive(Serialize)]
struct VmStateBody {
    state: VmState,
}

named_enum! {
    #[derive(Clone, Copy, Serialize, Deserialize)]
    pub enum SnapshotType {
        Full = "Full",
        // Only the pages written since the last snapshot or the load of one, into
        // a file that is there already. The VMM has to keep track of them.
        Diff = "Diff",
    }
}

#[derive(Serialize)]
struct SnapshotCreate<'a> {
    snapshot_type: SnapshotType,

    snapshot_path: &'a str,

    mem_file_path: &'a str,

    sync_snapshot_files: bool,
}

named_enum! {
    #[derive(Clone, Copy, Serialize, Deserialize)]
    enum BackendType {
        File = "File",
        Uffd = "Uffd",
    }
}

// Where a restored VM's memory comes from: a file it maps, or a page server
// on a Unix socket that fills it as the guest touches it.
#[derive(Debug, Clone, Copy)]
pub enum MemorySource<'a> {
    File(&'a str),
    PageServer(&'a str),
}

#[derive(Serialize)]
struct MemoryBackend<'a> {
    backend_type: BackendType,

    backend_path: &'a str,
}

#[derive(Serialize)]
struct VsockOverride<'a> {
    uds_path: &'a str,
}

#[derive(Serialize)]
struct SnapshotLoad<'a> {
    snapshot_path: &'a str,

    mem_backend: MemoryBackend<'a>,

    // Not part of a snapshot, so each load says it again.
    track_dirty_pages: bool,

    resume_vm: bool,

    vsock_override: VsockOverride<'a>,
}

#[derive(Serialize)]
struct BalloonBody {
    amount_mib: u64,
}

#[derive(Serialize)]
struct DriveBody<'a> {
    drive_id: &'a str,

    rate_limiter: RateLimiter,
}

#[derive(Serialize)]
struct RateLimiter {
    ops: TokenBucket,
}

// `size` requests in each `refill_time` milliseconds, or as many as come if both
// are 0.
#[derive(Serialize)]
struct TokenBucket {
    size: u32,

    refill_time: u64,
}

// no-slop-allow: require-deny-unknown-fields -- Firecracker's own document, which may gain fields
#[derive(Deserialize)]
struct BalloonStatistics {
    actual_mib: u64,
}

// no-slop-allow: require-deny-unknown-fields -- Firecracker's own document, which may gain fields
#[derive(Deserialize)]
struct Fault {
    fault_message: String,
}

// Whether the API takes requests. Firecracker's socket exists a moment before
// it listens.
pub fn listens(socket: &Path) -> io::Result<bool> {
    match UnixStream::connect(socket) {
        Ok(_) => Ok(true),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

pub fn set_state(socket: &Path, state: VmState) -> Result<()> {
    set_state_within(socket, state, REQUEST_TIMEOUT)
}

pub fn set_state_within(socket: &Path, state: VmState, timeout: Duration) -> Result<()> {
    send(socket, "PATCH", "/vm", &VmStateBody { state }, timeout)
}

// Has the guest give up memory until its balloon holds `amount_mib`.
pub fn set_balloon(socket: &Path, amount_mib: u64) -> Result<()> {
    send(
        socket,
        "PATCH",
        "/balloon",
        &BalloonBody { amount_mib },
        REQUEST_TIMEOUT,
    )
}

// Has the drive of the volume at `index` take only so many requests a second,
// or as many as come.
pub fn limit_volume(socket: &Path, index: usize, per_second: Option<u32>) -> Result<()> {
    let drive = volume_drive(index);
    send(
        socket,
        "PATCH",
        &format!("/drives/{drive}"),
        &DriveBody {
            drive_id: &drive,
            rate_limiter: RateLimiter {
                ops: TokenBucket {
                    size: per_second.unwrap_or_default(),
                    refill_time: per_second.map_or(0, |_| SECOND_MS),
                },
            },
        },
        REQUEST_TIMEOUT,
    )
}

// How much memory the balloon holds.
pub fn balloon_mib(socket: &Path) -> Result<u64> {
    let answer = request(socket, "GET", "/balloon/statistics", &[], REQUEST_TIMEOUT)?;
    Ok(serde_json::from_slice::<BalloonStatistics>(&answer)?.actual_mib)
}

// The files need not survive a crash of the host: what has to is sealed into
// others.
pub fn create_snapshot(
    socket: &Path,
    snapshot_type: SnapshotType,
    machine: &str,
    memory: &str,
) -> Result<()> {
    send(
        socket,
        "PUT",
        "/snapshot/create",
        &SnapshotCreate {
            snapshot_type,
            snapshot_path: machine,
            mem_file_path: memory,
            sync_snapshot_files: false,
        },
        REQUEST_TIMEOUT,
    )
}

pub fn load_snapshot(
    socket: &Path,
    machine: &str,
    memory: MemorySource<'_>,
    vsock: &str,
    track_changes: bool,
) -> Result<()> {
    let (backend_type, backend_path) = match memory {
        MemorySource::File(path) => (BackendType::File, path),
        MemorySource::PageServer(path) => (BackendType::Uffd, path),
    };
    send(
        socket,
        "PUT",
        "/snapshot/load",
        &SnapshotLoad {
            snapshot_path: machine,
            mem_backend: MemoryBackend {
                backend_type,
                backend_path,
            },
            track_dirty_pages: track_changes,
            resume_vm: false,
            vsock_override: VsockOverride { uds_path: vsock },
        },
        REQUEST_TIMEOUT,
    )
}

fn send(
    socket: &Path,
    method: &str,
    path: &str,
    body: &impl Serialize,
    timeout: Duration,
) -> Result<()> {
    request(socket, method, path, &serde_json::to_vec(body)?, timeout)?;
    Ok(())
}

// Makes one request and returns what it is answered.
fn request(
    socket: &Path,
    method: &str,
    path: &str,
    body: &[u8],
    timeout: Duration,
) -> Result<Vec<u8>> {
    let mut socket = UnixStream::connect(socket)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )?;
    socket.write_all(body)?;
    socket.flush()?;
    let (status, body) = read_response(socket)?;
    if (200..300).contains(&status) {
        return Ok(body);
    }

    let rejected = format!("the Firecracker API rejected {method} {path} with status {status}");
    Err(Error::internal(
        match serde_json::from_slice::<Fault>(&body) {
            Ok(fault) => format!("{rejected}: {}", fault.fault_message),
            Err(_) => rejected,
        },
    ))
}

fn read_response(input: impl io::Read) -> Result<(u16, Vec<u8>)> {
    let mut reader = io::BufReader::new(input.take(MAX_RESPONSE_BYTES));
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let status = line
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .ok_or_else(|| Error::internal("invalid Firecracker API status"))?;
    let mut length = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(Error::internal("incomplete Firecracker API headers"));
        }

        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value.trim().parse::<usize>().map_err(|error| {
                Error::internal("invalid Firecracker API content length").with_source(error)
            })?;
        }
    }

    if length > MAX_RESPONSE_BODY_BYTES {
        return Err(Error::internal("oversized Firecracker API response"));
    }

    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    Ok((status, body))
}
