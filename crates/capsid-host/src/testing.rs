use std::{
    io,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    process,
    sync::atomic::{AtomicU16, Ordering},
};

const FIRST_PORT: u16 = 20_000;

const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

pub fn free_address() -> io::Result<SocketAddr> {
    // Starts that differ per process, and by more than one port for
    // consecutive process IDs, keep concurrent test binaries apart.
    let [low, high, ..] = process::id().to_le_bytes();
    let start =
        FIRST_PORT + u16::from_le_bytes([low, high]).wrapping_mul(97) % (LAST_PORT - FIRST_PORT);
    let _ = NEXT.compare_exchange(0, start, Ordering::Relaxed, Ordering::Relaxed);
    for _ in FIRST_PORT..LAST_PORT {
        let port = NEXT.fetch_add(1, Ordering::Relaxed);
        if !(FIRST_PORT..LAST_PORT).contains(&port) {
            NEXT.store(FIRST_PORT, Ordering::Relaxed);
            continue;
        }

        // To listen here as a check would hand the listener to any process
        // that another test forks meanwhile, which keeps the port taken.
        let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        if TcpStream::connect(address).is_err() {
            return Ok(address);
        }
    }
    // no-slop-allow: no-literal-io-errors -- a test fixture that only tests call
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "no free loopback test port",
    ))
}
