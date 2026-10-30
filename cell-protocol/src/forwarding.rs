//! Attempt-scoped TCP forwarding and bounded, cancellable stream relays.

use std::{
    io::{self, Read, Write},
    mem,
    net::Shutdown,
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use serde::{Deserialize, Serialize};
use socket2::Socket;

/// Forwarding protocol, independent of application-management messages.
pub const VERSION: u32 = crate::VERSION;
/// Guest service that connects exclusively to declared guest loopback ports.
pub const PORT: u32 = 1026;
/// Maximum declared TCP publications per instance.
pub const MAX_PORTS: usize = 16;
/// Maximum concurrent connections, including handshakes, per instance and side.
pub const MAX_CONNECTIONS: usize = 16;
/// Bounded handshake and guest TCP connection timeout.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
const POLL: Duration = Duration::from_millis(200);
const IDLE: Duration = Duration::from_secs(300);
const STACK: usize = 256 * 1024;

/// One connection request. Payload bytes follow only after acceptance.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Forwarding protocol version.
    pub version: u32,
    /// Expected immutable VM boot identity.
    pub attempt: String,
    /// A port declared in this boot's immutable configuration.
    pub port: NonZeroU16,
}

/// Bounded connection acceptance. A failed connection is never replayed.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    /// Forwarding protocol version.
    pub version: u32,
    /// Actual VM boot identity.
    pub attempt: String,
    /// Whether the declared loopback TCP connection was established.
    pub accepted: bool,
}

/// Absolute deadline for a framed forwarding handshake, including partial reads.
pub struct Handshake {
    socket: Socket,
    deadline: Instant,
}

impl Handshake {
    /// Start one handshake deadline before consuming any peer-controlled bytes.
    pub fn new(socket: Socket) -> Self {
        Self {
            socket,
            deadline: Instant::now() + CONNECT_TIMEOUT,
        }
    }
    /// Continue with opaque stream bytes after the successful response.
    pub fn into_socket(self) -> Socket {
        self.socket
    }
    /// Remaining budget for the guest TCP connect after the request was read.
    pub fn remaining(&self) -> io::Result<Duration> {
        let duration = self.deadline.saturating_duration_since(Instant::now());
        if duration.is_zero() {
            Err(io::ErrorKind::TimedOut.into())
        } else {
            Ok(duration)
        }
    }
}

impl Read for Handshake {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.remaining()?))?;
        self.socket.read(bytes)
    }
}

impl Write for Handshake {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.remaining()?))?;
        self.socket.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}

/// One owner for connection workers. Dropping it cancels and joins every worker.
#[derive(Default)]
pub struct Connections {
    stop: Arc<AtomicBool>,
    jobs: Vec<JoinHandle<()>>,
}

impl Connections {
    /// Admit one bounded connection, or drop it when the service is full.
    pub fn spawn(
        &mut self,
        work: impl FnOnce(Arc<AtomicBool>) -> io::Result<()> + Send + 'static,
    ) -> io::Result<bool> {
        for job in mem::take(&mut self.jobs) {
            if job.is_finished() {
                let _ = job.join();
            } else {
                self.jobs.push(job);
            }
        }
        if self.stop.load(Ordering::Acquire) || self.jobs.len() >= MAX_CONNECTIONS {
            return Ok(false);
        }
        let stop = Arc::clone(&self.stop);
        self.jobs.push(
            thread::Builder::new()
                .name("tcp-forward".into())
                .stack_size(STACK)
                .spawn(move || {
                    let _ = work(stop);
                })?,
        );
        Ok(true)
    }
}

impl Drop for Connections {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for job in self.jobs.drain(..) {
            let _ = job.join();
        }
    }
}

struct Activity {
    origin: Instant,
    last: AtomicU64,
    failed: AtomicBool,
    stop: Arc<AtomicBool>,
}

impl Activity {
    fn touch(&self) {
        self.last
            .fetch_max(self.origin.elapsed().as_millis() as u64, Ordering::Relaxed);
    }
    fn cancelled(&self) -> bool {
        if self
            .origin
            .elapsed()
            .saturating_sub(Duration::from_millis(self.last.load(Ordering::Relaxed)))
            >= IDLE
        {
            self.failed.store(true, Ordering::Release);
        }
        self.stop.load(Ordering::Acquire) || self.failed.load(Ordering::Acquire)
    }
}

/// Maximum payload of one forwarding data frame.
pub const DATA_LIMIT: usize = 16 * 1024;

fn retry(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
    )
}

fn receive(source: &mut Socket, bytes: &mut [u8], activity: &Activity) -> io::Result<usize> {
    while !activity.cancelled() {
        match source.read(bytes) {
            Ok(count) => {
                if count > 0 {
                    activity.touch();
                }
                return Ok(count);
            }
            Err(error) if retry(&error) => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::ErrorKind::ConnectionAborted.into())
}

fn receive_exact(source: &mut Socket, bytes: &mut [u8], activity: &Activity) -> io::Result<()> {
    let mut offset = 0;
    while offset < bytes.len() {
        let count = receive(source, &mut bytes[offset..], activity)?;
        if count == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        offset += count;
    }
    Ok(())
}

fn send(target: &mut Socket, bytes: &[u8], activity: &Activity) -> io::Result<()> {
    let mut offset = 0;
    while offset < bytes.len() && !activity.cancelled() {
        match target.write(&bytes[offset..]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(count) => {
                offset += count;
                activity.touch();
            }
            Err(error) if retry(&error) => {}
            Err(error) => return Err(error),
        }
    }
    if offset == bytes.len() {
        Ok(())
    } else {
        Err(io::ErrorKind::ConnectionAborted.into())
    }
}

fn encode(mut tcp: Socket, mut transport: Socket, activity: &Activity) -> io::Result<()> {
    let mut bytes = [0; DATA_LIMIT];
    loop {
        let count = receive(&mut tcp, &mut bytes, activity)?;
        send(&mut transport, &(count as u32).to_be_bytes(), activity)?;
        if count == 0 {
            return Ok(());
        }
        send(&mut transport, &bytes[..count], activity)?;
    }
}

fn decode(mut transport: Socket, tcp: &mut Socket, activity: &Activity) -> io::Result<()> {
    let mut bytes = [0; DATA_LIMIT];
    loop {
        let mut header = [0; 4];
        receive_exact(&mut transport, &mut header, activity)?;
        let count = u32::from_be_bytes(header) as usize;
        if count == 0 {
            tcp.shutdown(Shutdown::Write)?;
            return Ok(());
        }
        if count > DATA_LIMIT {
            return Err(io::Error::other("oversized TCP data frame"));
        }
        receive_exact(&mut transport, &mut bytes[..count], activity)?;
        send(tcp, &bytes[..count], activity)?;
    }
}

/// Relay TCP through framed vsock data with backpressure and cancellation.
/// A zero-length frame closes only the TCP write half. A final receipt ensures
/// neither side closes Firecracker's transport before the peer consumed its FIN.
/// Uses two bounded-stack workers and at most 32 KiB of payload buffers.
pub fn relay(tcp: Socket, mut transport: Socket, stop: Arc<AtomicBool>) -> io::Result<()> {
    tcp.set_recv_buffer_size(64 * 1024)?;
    tcp.set_send_buffer_size(64 * 1024)?;
    for socket in [&tcp, &transport] {
        socket.set_read_timeout(Some(POLL))?;
        socket.set_write_timeout(Some(POLL))?;
    }
    let mut tcp_copy = tcp.try_clone()?;
    let wire_read = transport.try_clone()?;
    let wire_write = transport.try_clone()?;
    let activity = Arc::new(Activity {
        origin: Instant::now(),
        last: AtomicU64::new(0),
        failed: AtomicBool::new(false),
        stop,
    });
    let other = Arc::clone(&activity);
    let worker = thread::Builder::new()
        .name("tcp-return".into())
        .stack_size(STACK)
        .spawn(move || {
            let result = decode(wire_read, &mut tcp_copy, &other);
            if result.is_err() {
                other.failed.store(true, Ordering::Release);
            }
            result
        })?;
    let result = encode(tcp, wire_write, &activity);
    if result.is_err() {
        activity.failed.store(true, Ordering::Release);
    }
    let returned = worker
        .join()
        .map_err(|_| io::Error::other("TCP relay worker panicked"))?;
    result.and(returned)?;
    send(&mut transport, b"DONE", &activity)?;
    let mut receipt = [0; 4];
    receive_exact(&mut transport, &mut receipt, &activity)?;
    if &receipt != b"DONE" {
        return Err(io::Error::other("invalid TCP completion receipt"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    fn socket(stream: UnixStream) -> Socket {
        OwnedFd::from(stream).into()
    }

    #[test]
    fn half_close_preserves_full_request_and_reverse_response() -> io::Result<()> {
        let (mut client, left) = UnixStream::pair()?;
        let (right, mut server) = UnixStream::pair()?;
        let (host_wire, guest_wire) = UnixStream::pair()?;
        let stop = Arc::new(AtomicBool::new(false));
        let guest_stop = Arc::clone(&stop);
        let relay = thread::spawn(move || relay(socket(left), socket(host_wire), stop));
        let guest =
            thread::spawn(move || super::relay(socket(right), socket(guest_wire), guest_stop));
        let producer = thread::spawn(move || -> io::Result<Vec<u8>> {
            client.write_all(&vec![17; 256 * 1024])?;
            client.shutdown(Shutdown::Write)?;
            let mut response = Vec::new();
            client.read_to_end(&mut response)?;
            Ok(response)
        });
        let mut request = Vec::new();
        server.read_to_end(&mut request)?;
        assert_eq!(request, vec![17; 256 * 1024]);
        server.write_all(b"response after request EOF")?;
        server.shutdown(Shutdown::Write)?;
        assert_eq!(
            producer
                .join()
                .map_err(|_| io::Error::other("producer panicked"))??,
            b"response after request EOF"
        );
        relay
            .join()
            .map_err(|_| io::Error::other("relay panicked"))??;
        guest
            .join()
            .map_err(|_| io::Error::other("guest relay panicked"))??;
        Ok(())
    }

    #[test]
    fn cancellation_interrupts_two_idle_directions() -> io::Result<()> {
        let (_client, left) = UnixStream::pair()?;
        let (right, _server) = UnixStream::pair()?;
        let stop = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&stop);
        let worker = thread::spawn(move || relay(socket(left), socket(right), flag));
        thread::sleep(Duration::from_millis(50));
        assert!(!worker.is_finished());
        let started = Instant::now();
        stop.store(true, Ordering::Release);
        let result = worker
            .join()
            .map_err(|_| io::Error::other("relay panicked"))?;
        assert!(result.is_err());
        assert!(started.elapsed() < Duration::from_secs(2));
        Ok(())
    }

    #[test]
    fn partial_handshake_bytes_do_not_extend_absolute_deadline() -> io::Result<()> {
        let (source, mut client) = UnixStream::pair()?;
        let writer = thread::spawn(move || {
            for _ in 0..20 {
                if client.write_all(&[0]).is_err() {
                    break;
                }
                thread::sleep(Duration::from_millis(200));
            }
        });
        let mut handshake = Handshake::new(socket(source));
        let started = Instant::now();
        let result = handshake.read_exact(&mut [0; 20]);
        assert!(result.is_err());
        assert!(started.elapsed() < Duration::from_secs(3));
        drop(handshake);
        writer
            .join()
            .map_err(|_| io::Error::other("writer panicked"))?;
        Ok(())
    }

    #[test]
    fn connection_limit_includes_workers_that_are_waiting_for_input() -> io::Result<()> {
        let mut pool = Connections::default();
        for _ in 0..MAX_CONNECTIONS {
            assert!(pool.spawn(|stop| {
                while !stop.load(Ordering::Acquire) {
                    thread::sleep(Duration::from_millis(10));
                }
                Ok(())
            })?);
        }
        assert!(!pool.spawn(|_| Ok(()))?);
        let started = Instant::now();
        drop(pool);
        assert!(started.elapsed() < Duration::from_secs(2));
        Ok(())
    }
}
