//! A throwaway container's check that its runtime carries the channel in both
//! directions and keeps root filesystem writes across a restart.

use std::{
    fs,
    io::{self, Write},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use crate::transport::Transport;
use cell_protocol::boot::{PROBE_PORT, Platform};

const MARKER: &str = "/.cell-probe";
const DEADLINE: Duration = Duration::from_secs(20);

/// Report `fresh` on the first start and `kept` once the marker survived a
/// restart, then answer one host connection.
pub(crate) fn run() -> io::Result<()> {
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
