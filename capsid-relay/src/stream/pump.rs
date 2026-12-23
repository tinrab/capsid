use std::{
    io::{self, Read as _, Write as _},
    net::Shutdown,
    os::{fd::OwnedFd, unix::net::UnixStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use capsid_core::{
    sync::lock,
    units::{KIB, bytes_usize},
};
use capsid_protocol::stream::RESUME_TIMEOUT;
use rustix::{
    event::{self, EventfdFlags, PollFd, PollFlags, Timespec},
    io::{self as rustix_io, Errno},
};
use socket2::Socket;

use crate::{WORKER_STACK_BYTES, invalid, retry, stream::link::Link};

const CHUNK_BYTES: usize = bytes_usize(16 * KIB);

// How soon the side that opened an idle stream notices that its connection was
// cut.
const PING_INTERVAL: Duration = Duration::from_secs(1);

const RECONNECT_DELAY: Duration = Duration::from_millis(50);

// Connects to the other side and tells it which stream the connection is for.
pub(crate) type Connect = Box<dyn Fn() -> io::Result<Socket> + Send>;

#[derive(Default)]
struct Messages {
    wire: Option<Socket>,

    // When the stream ends, whether the other side has everything or not.
    closing: Option<Instant>,
}

// How others reach the thread of a stream.
pub(crate) struct Mailbox {
    messages: Mutex<Messages>,

    wake: OwnedFd,
}

impl Mailbox {
    pub(crate) fn create() -> io::Result<Self> {
        Ok(Self {
            messages: Mutex::default(),
            wake: event::eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK)?,
        })
    }

    // Carries the stream over `wire` from now on.
    pub(crate) fn resume(&self, wire: Socket) -> io::Result<()> {
        lock(&self.messages).wire = Some(wire);
        self.wake()
    }

    pub(crate) fn close(&self, deadline: Instant) -> io::Result<()> {
        lock(&self.messages).closing = Some(deadline);
        self.wake()
    }

    fn wake(&self) -> io::Result<()> {
        rustix_io::write(&self.wake, &1_u64.to_ne_bytes())?;
        Ok(())
    }

    fn read(&self) -> (Option<Socket>, Option<Instant>) {
        let _ = rustix_io::read(&self.wake, &mut [0; size_of::<u64>()]);
        let mut messages = lock(&self.messages);
        (messages.wire.take(), messages.closing)
    }
}

// Moves the bytes of one stream between its local socket and the connection
// that carries it.
pub(crate) struct Pump {
    local: UnixStream,

    link: Link,

    wire: Option<Socket>,

    mailbox: Arc<Mailbox>,

    // Only the side that opened the stream connects again.
    connect: Option<Connect>,

    // Since when the stream has heard nothing on a connection of its own.
    cut: Option<Instant>,

    closing: Option<Instant>,
}

impl Pump {
    // Returns the socket on which the stream is used.
    pub(crate) fn spawn(
        wire: Socket,
        connect: Option<Connect>,
        mailbox: Arc<Mailbox>,
        ended: impl FnOnce() + Send + 'static,
    ) -> io::Result<UnixStream> {
        let (used, local) = UnixStream::pair()?;
        local.set_nonblocking(true)?;
        wire.set_nonblocking(true)?;
        let mut pump = Self {
            local,
            link: Link::default(),
            wire: Some(wire),
            mailbox,
            connect,
            cut: None,
            closing: None,
        };
        thread::Builder::new()
            .name("stream".into())
            .stack_size(WORKER_STACK_BYTES)
            .spawn(move || {
                // Whoever uses the socket sees that the stream ended early.
                let _ = pump.run();
                drop(pump);
                ended();
            })?;
        Ok(used)
    }

    fn run(&mut self) -> io::Result<()> {
        while !self.link.finished() {
            let deadline = self.deadline();
            if deadline.is_some_and(|deadline| deadline <= Instant::now()) {
                return Err(io::ErrorKind::TimedOut.into());
            }

            if self.wire.is_none() && !self.reconnect()? {
                thread::sleep(RECONNECT_DELAY);
                continue;
            }

            self.step(deadline)?;
        }
        Ok(())
    }

    fn deadline(&self) -> Option<Instant> {
        let resumed = self.cut.map(|cut| cut + RESUME_TIMEOUT);
        match (resumed, self.closing) {
            (Some(resumed), Some(closing)) => Some(resumed.min(closing)),
            (resumed, closing) => resumed.or(closing),
        }
    }

    // Whether the stream has a connection again, or waits for the other side to
    // bring one. A connection that fails is tried again until the deadline.
    fn reconnect(&mut self) -> io::Result<bool> {
        // Nobody resumes a stream that is closed, such as one of a guest that
        // was restored.
        if self.closing.is_some() {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }

        let Some(connect) = &self.connect else {
            return Ok(true);
        };
        let Ok(wire) = connect() else {
            return Ok(false);
        };
        wire.set_nonblocking(true)?;
        self.wire = Some(wire);
        Ok(true)
    }

    fn lose(&mut self) {
        self.wire = None;
        self.link.begin();
        if self.cut.is_none() {
            self.cut = Some(Instant::now());
        } else if self.connect.is_some() {
            thread::sleep(RECONNECT_DELAY);
        }
    }

    fn step(&mut self, deadline: Option<Instant>) -> io::Result<()> {
        let mut wanted = PollFlags::empty();
        wanted.set(PollFlags::IN, self.link.room() > 0);
        wanted.set(PollFlags::OUT, !self.link.arrived().is_empty());
        // A socket that was closed reports it as long as anyone asks.
        let watched = !wanted.is_empty() || !(self.link.stopped() || self.link.arrived_whole());

        let mut carried = PollFlags::IN;
        carried.set(PollFlags::OUT, !self.link.output().is_empty());
        let mut sockets = Vec::with_capacity(3);
        sockets.push(PollFd::new(&self.mailbox.wake, PollFlags::IN));
        if watched {
            sockets.push(PollFd::new(&self.local, wanted));
        }

        if let Some(wire) = &self.wire {
            sockets.push(PollFd::new(wire, carried));
        }

        let pings = self.connect.is_some() && self.wire.is_some();
        let mut timeout = deadline.map(|at| at.saturating_duration_since(Instant::now()));
        if pings {
            timeout = Some(timeout.map_or(PING_INTERVAL, |timeout| timeout.min(PING_INTERVAL)));
        }

        let timeout = timeout
            .map(Timespec::try_from)
            .transpose()
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let ready = match event::poll(&mut sockets, timeout.as_ref()) {
            Ok(ready) => ready,
            Err(Errno::INTR) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let events = |index: usize| {
            sockets
                .get(index)
                .map_or(PollFlags::empty(), PollFd::revents)
        };
        let woken = !events(0).is_empty();
        let local = if watched {
            events(1)
        } else {
            PollFlags::empty()
        };
        let wire = events(1 + usize::from(watched));
        drop(sockets);

        if ready == 0 && pings {
            self.link.ping();
        }

        if !local.is_empty() {
            self.serve_local(local)?;
        }

        if !wire.is_empty() {
            self.serve_wire(wire)?;
        }

        if woken {
            let (wire, closing) = self.mailbox.read();
            self.closing = closing;
            if let Some(wire) = wire {
                wire.set_nonblocking(true)?;
                self.link.begin();
                self.wire = Some(wire);
            }
        }
        Ok(())
    }

    fn serve_local(&mut self, events: PollFlags) -> io::Result<()> {
        if events.intersects(PollFlags::HUP | PollFlags::ERR) {
            self.link.stop();
        }

        let room = self.link.room().min(CHUNK_BYTES);
        if room > 0 {
            let mut bytes = [0; CHUNK_BYTES];
            match self.local.read(&mut bytes[..room]) {
                Ok(0) => self.link.end(),
                Ok(count) => self.link.push(&bytes[..count]),
                Err(error) if retry(&error) => {}
                Err(_) => self.link.end(),
            }
        }

        self.deliver()
    }

    // Hands what arrived to the local socket.
    fn deliver(&mut self) -> io::Result<()> {
        while !self.link.arrived().is_empty() {
            match self.local.write(self.link.arrived()) {
                Ok(count) => self.link.take(count),
                Err(error) if retry(&error) => break,
                Err(_) => self.link.stop(),
            }
        }

        if self.link.arrived_whole() && !self.link.stopped() {
            ignore_closed(self.local.shutdown(Shutdown::Write))?;
        }
        Ok(())
    }

    fn serve_wire(&mut self, events: PollFlags) -> io::Result<()> {
        if events.contains(PollFlags::OUT) && !self.send() {
            self.lose();
            return Ok(());
        }

        if !events.intersects(PollFlags::IN | PollFlags::HUP | PollFlags::ERR) {
            return Ok(());
        }

        let Some(wire) = &mut self.wire else {
            return Ok(());
        };
        let mut bytes = [0; CHUNK_BYTES];
        match wire.read(&mut bytes) {
            Ok(count @ 1..) => {
                self.cut = None;
                let ended = self.link.ended();
                self.link.receive(&bytes[..count]).map_err(invalid)?;
                if self.link.ended() && !ended {
                    ignore_closed(self.local.shutdown(Shutdown::Read))?;
                }
                self.deliver()
            }
            Err(error) if retry(&error) => Ok(()),
            Ok(0) | Err(_) => {
                self.lose();
                Ok(())
            }
        }
    }

    // Whether the connection still takes bytes.
    fn send(&mut self) -> bool {
        let Some(wire) = &mut self.wire else {
            return true;
        };
        while !self.link.output().is_empty() {
            match wire.write(self.link.output()) {
                Ok(count @ 1..) => self.link.sent(count),
                Err(error) if retry(&error) => return true,
                Ok(0) | Err(_) => return false,
            }
        }
        true
    }
}

fn ignore_closed(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
        result => result,
    }
}
