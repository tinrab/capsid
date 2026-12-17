use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{Error, Result};

const TIMEOUT: Duration = Duration::from_secs(120);
const MAX_RESPONSE_BYTES: u64 = 64 * 1024;
const MAX_RESPONSE_BODY_BYTES: usize = 32 * 1024;

// Firecracker spells its states in PascalCase.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmState {
    Paused,

    Resumed,

    #[serde(other)]
    Other,
}

#[derive(Serialize)]
struct VmStateBody {
    state: VmState,
}

#[derive(Deserialize)]
struct InstanceInfo {
    #[serde(default)]
    state: Option<VmState>,
}

#[derive(Serialize)]
enum SnapshotType {
    Full,
}

#[derive(Serialize)]
struct SnapshotCreate<'a> {
    snapshot_type: SnapshotType,
    snapshot_path: &'a str,
    mem_file_path: &'a str,
}

#[derive(Serialize)]
enum BackendType {
    File,
    Uffd,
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
    resume_vm: bool,
    vsock_override: VsockOverride<'a>,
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

pub fn state(socket: &Path) -> Result<Option<VmState>> {
    let info: InstanceInfo = serde_json::from_value(send(socket, "GET", "/", None)?)?;
    Ok(info.state)
}

pub fn set_state(socket: &Path, state: VmState) -> Result<()> {
    send_json(socket, "PATCH", "/vm", &VmStateBody { state })
}

pub fn create_snapshot(socket: &Path, machine: &str, memory: &str) -> Result<()> {
    send_json(
        socket,
        "PUT",
        "/snapshot/create",
        &SnapshotCreate {
            snapshot_type: SnapshotType::Full,
            snapshot_path: machine,
            mem_file_path: memory,
        },
    )
}

pub fn load_snapshot(
    socket: &Path,
    machine: &str,
    memory: MemorySource<'_>,
    vsock: &str,
) -> Result<()> {
    let (backend_type, backend_path) = match memory {
        MemorySource::File(path) => (BackendType::File, path),
        MemorySource::PageServer(path) => (BackendType::Uffd, path),
    };
    send_json(
        socket,
        "PUT",
        "/snapshot/load",
        &SnapshotLoad {
            snapshot_path: machine,
            mem_backend: MemoryBackend {
                backend_type,
                backend_path,
            },
            resume_vm: false,
            vsock_override: VsockOverride { uds_path: vsock },
        },
    )
}

fn send_json(socket: &Path, method: &str, path: &str, body: &impl Serialize) -> Result<()> {
    send(socket, method, path, Some(serde_json::to_vec(body)?))?;
    Ok(())
}

fn send(socket: &Path, method: &str, path: &str, body: Option<Vec<u8>>) -> Result<Value> {
    let bytes = body.unwrap_or_default();
    let mut socket = UnixStream::connect(socket)?;
    socket.set_read_timeout(Some(TIMEOUT))?;
    socket.set_write_timeout(Some(TIMEOUT))?;
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        bytes.len()
    )?;
    socket.write_all(&bytes)?;
    socket.flush()?;
    let mut reader = io::BufReader::new(socket.take(MAX_RESPONSE_BYTES));
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let status: u16 = line
        .split_whitespace()
        .nth(1)
        .and_then(|status| status.parse().ok())
        .ok_or_else(|| Error::invalid("invalid Firecracker API status"))?;
    let mut length = 0;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(Error::invalid("incomplete Firecracker API headers"));
        }

        if line == "\r\n" {
            break;
        }
        if let Some((name, value)) = line.split_once(':')
            && name.eq_ignore_ascii_case("content-length")
        {
            length = value
                .trim()
                .parse::<usize>()
                .map_err(|_| Error::invalid("invalid Firecracker API content length"))?;
        }
    }

    if length > MAX_RESPONSE_BODY_BYTES {
        return Err(Error::invalid("oversized Firecracker API response"));
    }

    let mut body = vec![0; length];
    reader.read_exact(&mut body)?;
    if !(200..300).contains(&status) {
        return Err(Error::internal(format!(
            "the Firecracker API rejected {method} {path} with status {status}"
        )));
    }
    if body.is_empty() {
        Ok(Value::Null)
    } else {
        Ok(serde_json::from_slice(&body)?)
    }
}
