use std::{
    fs,
    io::{self, Write},
    net::{Ipv4Addr, TcpListener},
    path::Path,
    thread,
    time::{Duration, Instant},
};

use cell_protocol::boot::{PROBE_PORT, Platform};

use crate::transport::Transport;

const MARKER: &str = "/.cell-probe";
const GPU_CONTROL: &str = "/dev/nvidiactl";
const DEADLINE: Duration = Duration::from_secs(20);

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
