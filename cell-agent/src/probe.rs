//! A throwaway container's check that its runtime carries the channel in both
//! directions, gives the container a loopback interface, and keeps root
//! filesystem writes across a restart.

use std::{
    fs,
    io::{self, Write},
    net::{Ipv4Addr, TcpListener},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use crate::transport::Transport;
use cell_protocol::boot::{PROBE_PORT, Platform};

const MARKER: &str = "/.cell-probe";
const GPU_CONTROL: &str = "/dev/nvidiactl";
const DEADLINE: Duration = Duration::from_secs(20);

/// Report `fresh` on the first start and `kept` once the marker survived a
/// restart, then answer one host connection. With `gpu`, a missing NVIDIA
/// control device fails the probe first.
pub(crate) fn run(gpu: bool) -> io::Result<()> {
    if gpu && !Path::new(GPU_CONTROL).exists() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "the container has no NVIDIA control device",
        ));
    }
    TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
    let transport = Transport::for_platform(Platform::Container);
    let listener = transport.listen(PROBE_PORT)?;
    let kept = Path::new(MARKER).exists();
    if !kept {
        fs::File::create(MARKER)?.sync_all()?;
    }
    let mut host = transport.connect(PROBE_PORT)?;
    host.write_all(if kept { b"kept\n" } else { b"fresh\n" })?;
    listener.set_nonblocking(true)?;
    let deadline = Instant::now() + DEADLINE;
    loop {
        match listener.accept() {
            Ok(mut stream) => {
                stream.set_nonblocking(false)?;
                return stream.write_all(b"ok\n");
            }
            Err(error)
                if error.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline =>
            {
                thread::sleep(Duration::from_millis(20));
            }
            Err(error) => return Err(error),
        }
    }
}
