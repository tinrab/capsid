use std::{
    io::{self, BufRead as _, Read as _, Write as _},
    os::unix::net::UnixStream,
    path::Path,
    time::Duration,
};

use capsid_core::{
    named_enum,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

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
    enum SnapshotType {
        Full = "Full",
    }
}

#[derive(Serialize)]
struct SnapshotCreate<'a> {
    snapshot_type: SnapshotType,

    snapshot_path: &'a str,

    mem_file_path: &'a str,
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

    resume_vm: bool,

    vsock_override: VsockOverride<'a>,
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

pub fn create_snapshot(socket: &Path, machine: &str, memory: &str) -> Result<()> {
    send(
        socket,
        "PUT",
        "/snapshot/create",
        &SnapshotCreate {
            snapshot_type: SnapshotType::Full,
            snapshot_path: machine,
            mem_file_path: memory,
        },
        REQUEST_TIMEOUT,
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
    let bytes = serde_json::to_vec(body)?;
    let mut socket = UnixStream::connect(socket)?;
    socket.set_read_timeout(Some(timeout))?;
    socket.set_write_timeout(Some(timeout))?;
    write!(
        socket,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
        bytes.len()
    )?;
    socket.write_all(&bytes)?;
    socket.flush()?;
    let (status, body) = read_response(socket)?;
    if (200..300).contains(&status) {
        return Ok(());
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

#[cfg(test)]
mod tests {
    use std::{os::unix::net::UnixListener, thread};

    use capsid_core::{testing::Result, thread::JoinExt as _};

    use super::*;

    #[test]
    fn test_a_rejected_request_says_why() -> Result {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("api.sock");
        let listener = UnixListener::bind(&path)?;
        let vmm = thread::spawn(move || -> io::Result<()> {
            let (mut stream, _) = listener.accept()?;
            let mut request = io::BufReader::new(stream.try_clone()?);
            let mut line = String::new();
            while line != "\r\n" {
                line.clear();
                request.read_line(&mut line)?;
            }

            // Closing the socket with bytes unread would reset the reply.
            request.read_exact(&mut [0; br#"{"state":"Resumed"}"#.len()])?;
            let body = r#"{"fault_message":"the VM runs already"}"#;
            write!(
                stream,
                "HTTP/1.1 400 \r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            )
        });
        let error = set_state(&path, VmState::Resumed)
            .err()
            .ok_or("a rejected request succeeded")?;
        assert_eq!(
            error.to_string(),
            "the Firecracker API rejected PATCH /vm with status 400: the VM runs already"
        );
        vmm.join_named("VMM")??;
        Ok(())
    }
}
