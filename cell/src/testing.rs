//! Helpers shared by unit tests.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr, TcpListener},
    process,
    sync::atomic::{AtomicU16, Ordering},
};

/// First and last ports handed out, below Linux's ephemeral range (from
/// 32768), so the kernel never assigns one to an outgoing connection.
const FIRST_PORT: u16 = 20_000;
const LAST_PORT: u16 = 32_000;

static NEXT: AtomicU16 = AtomicU16::new(0);

/// A free loopback address that no other test in this process receives, for
/// a service that binds it itself later. Binding port 0 and closing it leaves
/// that port to be taken by any concurrent test in between.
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
