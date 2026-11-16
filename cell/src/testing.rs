use std::{
    io::{self, Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener},
    process,
    sync::atomic::{AtomicU16, Ordering},
};

pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const FIRST_PORT: u16 = 20_000;

const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

pub(crate) fn free_address() -> io::Result<SocketAddr> {
    // A per-process start keeps concurrent test binaries apart.
    let start = FIRST_PORT + (process::id() % 4_000) as u16;
    let _ = NEXT.compare_exchange(0, start, Ordering::Relaxed, Ordering::Relaxed);
    for _ in FIRST_PORT..LAST_PORT {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        if !(FIRST_PORT..LAST_PORT).contains(&port) {
            NEXT.store(FIRST_PORT, Ordering::Relaxed);
            continue;
        }
        if let Ok(listener) = TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
            return listener.local_addr();
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "no free loopback test port",
    ))
}

// The host side of a fake guest's forwarding port: answers the Firecracker
// vsock CONNECT line and reads the forwarding request.
pub(crate) fn accept_forwarding(
    stream: &mut (impl Read + Write),
) -> io::Result<cell_protocol::forwarding::Request> {
    let mut line = Vec::new();
    while !line.ends_with(b"\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        line.push(byte[0]);
    }
    if line != format!("CONNECT {}\n", cell_protocol::ports::FORWARDING).as_bytes() {
        return Err(io::Error::other("unexpected vsock request"));
    }

    stream.write_all(b"OK 1026\n")?;
    cell_protocol::read_frame(stream)
}
