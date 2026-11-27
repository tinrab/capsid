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

use cell_protocol::forwarding::{CONNECT_TIMEOUT, MAX_CONNECTIONS, MAX_DATA_BYTES, RECEIPT};
use socket2::Socket;

pub const WORKER_STACK_BYTES: usize = 256 * 1024;

const POLL: Duration = Duration::from_millis(200);

const IDLE: Duration = Duration::from_secs(300);

const SOCKET_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone, Default)]
pub struct StopFlag(Arc<AtomicBool>);

impl StopFlag {
    pub fn new() -> Self {
        Self::default()
    }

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
            deadline: Instant::now() + CONNECT_TIMEOUT,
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

#[derive(Default)]
pub struct Connections {
    stop: StopFlag,
    jobs: Vec<JoinHandle<()>>,
}

impl Connections {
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

        if self.stop.is_stopped() || self.jobs.len() >= MAX_CONNECTIONS {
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
            .fetch_max(self.origin.elapsed().as_millis() as u64, Ordering::Relaxed);
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
    }

    fn cancelled(&self) -> bool {
        if self
            .origin
            .elapsed()
            .saturating_sub(Duration::from_millis(self.last.load(Ordering::Relaxed)))
            >= IDLE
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
        send(&mut transport, &(count as u32).to_be_bytes(), activity)?;
        if count == 0 {
            return Ok(());
        }

        send(&mut transport, &bytes[..count], activity)?;
    }
}

fn decode(mut transport: Socket, tcp: &mut Socket, activity: &Activity) -> io::Result<()> {
    let mut bytes = [0; MAX_DATA_BYTES];
    loop {
        let mut header = [0; 4];
        receive_exact(&mut transport, &mut header, activity)?;
        let count = u32::from_be_bytes(header) as usize;
        if count == 0 {
            tcp.shutdown(Shutdown::Write)?;
            return Ok(());
        }

        if count > MAX_DATA_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "oversized TCP data frame",
            ));
        }

        receive_exact(&mut transport, &mut bytes[..count], activity)?;
        send(tcp, &bytes[..count], activity)?;
    }
}

pub fn relay(tcp: Socket, mut transport: Socket, stop: StopFlag) -> io::Result<()> {
    tcp.set_recv_buffer_size(SOCKET_BUFFER_BYTES)?;
    tcp.set_send_buffer_size(SOCKET_BUFFER_BYTES)?;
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

    let returned = worker.join().map_err(|_| {
        // no-slop-allow: no-literal-io-errors -- this I/O-only crate reports a lost relay worker as a transport failure
        io::Error::other("TCP relay worker panicked")
    })?;
    result.and(returned)?;
    send(&mut transport, RECEIPT, &activity)?;
    let mut receipt = [0; 4];
    receive_exact(&mut transport, &mut receipt, &activity)?;
    if &receipt != RECEIPT {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid TCP completion receipt",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
