use std::{
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    process,
    sync::atomic::{AtomicU16, Ordering},
};

#[cfg(test)]
pub(crate) type Result<T = (), E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

const FIRST_PORT: u16 = 20_000;

const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

pub fn free_address() -> io::Result<SocketAddr> {
    // Starts that differ per process, and by more than one port for
    // consecutive process IDs, keep concurrent test binaries apart.
    let span = u32::from(LAST_PORT - FIRST_PORT);
    let start = FIRST_PORT + (process::id().wrapping_mul(97) % span) as u16;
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
    // no-slop-allow: no-literal-io-errors -- a test fixture that only tests call
    Err(io::Error::new(
        io::ErrorKind::AddrInUse,
        "no free loopback test port",
    ))
}
