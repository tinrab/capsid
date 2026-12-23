mod conversion;
mod stream;

use std::{
    io::{self, Read, Write},
    mem,
    net::Shutdown,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use capsid_core::{
    millis,
    thread::JoinExt as _,
    units::{KIB, bytes_usize},
};
use capsid_protocol::{
    Error as ProtocolError,
    forwarding::{
        DATA_HEADER_BYTES, GUEST_TIMEOUT, MAX_CONNECTIONS, MAX_DATA_BYTES, RECEIPT, data_header,
        data_length, verify_receipt,
    },
};
use socket2::Socket;

pub use stream::{Streams, open};

pub const WORKER_STACK_BYTES: usize = bytes_usize(256 * KIB);

const POLL_INTERVAL: Duration = Duration::from_millis(200);

const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

const SOCKET_BUFFER_BYTES: usize = bytes_usize(64 * KIB);

#[derive(Clone, Default)]
pub struct StopFlag(Arc<AtomicBool>);

impl StopFlag {
    pub fn stop(&self) {
        self.0.store(true, Ordering::Release);
    }

    pub fn is_stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

pub struct Handshake {
    socket: Socket,

    deadline: Instant,
}

impl Handshake {
    pub fn new(socket: Socket) -> Self {
        Self {
            socket,
            deadline: Instant::now() + GUEST_TIMEOUT,
        }
    }

    pub fn socket(&self) -> &Socket {
        &self.socket
    }

    pub fn into_socket(self) -> Socket {
        self.socket
    }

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

pub struct Connections {
    stop: StopFlag,

    jobs: Vec<JoinHandle<()>>,

    limit: usize,
}

impl Default for Connections {
    fn default() -> Self {
        Self::new(MAX_CONNECTIONS)
    }
}

impl Connections {
    pub fn new(limit: usize) -> Self {
        Self {
            stop: StopFlag::default(),
            jobs: Vec::new(),
            limit,
        }
    }

    pub fn spawn(
        &mut self,
        work: impl FnOnce(StopFlag) -> io::Result<()> + Send + 'static,
    ) -> io::Result<bool> {
        for job in mem::take(&mut self.jobs) {
            if job.is_finished() {
                let _ = job.join();
            } else {
                self.jobs.push(job);
            }
        }

        if self.stop.is_stopped() || self.jobs.len() >= self.limit {
            return Ok(false);
        }

        let stop = self.stop.clone();
        self.jobs.push(
            thread::Builder::new()
                .name("tcp-forward".into())
                .stack_size(WORKER_STACK_BYTES)
                .spawn(move || {
                    let _ = work(stop);
                })?,
        );
        Ok(true)
    }
}

impl Drop for Connections {
    fn drop(&mut self) {
        self.stop.stop();
        for job in self.jobs.drain(..) {
            let _ = job.join();
        }
    }
}

struct Activity {
    origin: Instant,

    last: AtomicU64,

    failed: AtomicBool,

    stop: StopFlag,
}

impl Activity {
    fn touch(&self) {
        self.last
            .fetch_max(millis(self.origin.elapsed()), Ordering::Relaxed);
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
    }

    fn cancelled(&self) -> bool {
        if self
            .origin
            .elapsed()
            .saturating_sub(Duration::from_millis(self.last.load(Ordering::Relaxed)))
            >= IDLE_TIMEOUT
        {
            self.fail();
        }
        self.stop.is_stopped() || self.failed.load(Ordering::Acquire)
    }
}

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
    let mut bytes = [0; MAX_DATA_BYTES];
    loop {
        let count = receive(&mut tcp, &mut bytes, activity)?;
        send(
            &mut transport,
            &data_header(count).map_err(invalid)?,
            activity,
        )?;
        if count == 0 {
            return Ok(());
        }

        send(&mut transport, &bytes[..count], activity)?;
    }
}

fn decode(mut transport: Socket, tcp: &mut Socket, activity: &Activity) -> io::Result<()> {
    let mut bytes = [0; MAX_DATA_BYTES];
    loop {
        let mut header = [0; DATA_HEADER_BYTES];
        receive_exact(&mut transport, &mut header, activity)?;
        let Some(count) = data_length(header).map_err(invalid)? else {
            tcp.shutdown(Shutdown::Write)?;
            return Ok(());
        };

        receive_exact(&mut transport, &mut bytes[..count], activity)?;
        send(tcp, &bytes[..count], activity)?;
    }
}

pub fn relay(tcp: Socket, mut transport: Socket, stop: StopFlag) -> io::Result<()> {
    tcp.set_recv_buffer_size(SOCKET_BUFFER_BYTES)?;
    tcp.set_send_buffer_size(SOCKET_BUFFER_BYTES)?;
    for socket in [&tcp, &transport] {
        socket.set_read_timeout(Some(POLL_INTERVAL))?;
        socket.set_write_timeout(Some(POLL_INTERVAL))?;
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
        .stack_size(WORKER_STACK_BYTES)
        .spawn(move || {
            let result = decode(wire_read, &mut tcp_copy, &other);
            if result.is_err() {
                other.fail();
            }
            result
        })?;
    let result = encode(tcp, wire_write, &activity);
    if result.is_err() {
        activity.fail();
    }

    let returned = worker.join_named("TCP relay worker")?;
    result.and(returned)?;
    send(&mut transport, RECEIPT, &activity)?;
    let mut receipt = [0; RECEIPT.len()];
    receive_exact(&mut transport, &mut receipt, &activity)?;
    verify_receipt(receipt).map_err(invalid)
}

fn invalid(error: ProtocolError) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

#[cfg(test)]
mod tests;
