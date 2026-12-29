mod link;
mod pump;

use std::{
    collections::BTreeMap,
    io::{self, Write as _},
    os::unix::net::UnixStream,
    sync::{
        Arc, Condvar, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use capsid_core::sync::lock;
use capsid_protocol::{
    StreamId, read_frame,
    stream::{Frame, Open, RESUME_TIMEOUT},
    write_frame,
};
use pump::{Mailbox, Pump};
use socket2::Socket;

use crate::{Handshake, invalid};

// How long the other side may take to read the rest of a stream that is closed.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(1);

// Opens a stream over `wire`, and goes on over what `connect` connects to each
// time that connection is cut. The socket is used like the connection itself.
pub fn open(
    wire: Socket,
    connect: impl Fn() -> io::Result<Socket> + Send + 'static,
) -> io::Result<UnixStream> {
    let stream = StreamId::new();
    let wire = greeted(wire, Open::new(stream, false))?;
    let again = move || greeted(connect()?, Open::new(stream, true));
    let mailbox = Arc::new(Mailbox::create()?);
    Pump::spawn(wire, Some(Box::new(again)), mailbox, || {})
}

fn greeted(mut wire: Socket, open: Open) -> io::Result<Socket> {
    wire.set_write_timeout(Some(RESUME_TIMEOUT))?;
    write_frame(&mut wire, &open)?;
    Ok(wire)
}

struct Live {
    limit: usize,

    // Set once the streams close, after which no new one is taken.
    closed: AtomicBool,

    streams: Mutex<BTreeMap<StreamId, Arc<Mailbox>>>,

    ended: Condvar,
}

// The streams that the other side opened and that haven't ended.
#[derive(Clone)]
pub struct Streams(Arc<Live>);

impl Streams {
    pub fn new(limit: usize) -> Self {
        Self(Arc::new(Live {
            limit,
            closed: AtomicBool::new(false),
            streams: Mutex::default(),
            ended: Condvar::new(),
        }))
    }

    // Reads what a connection is for, and returns the socket of a new stream, or
    // nothing if the connection resumes one.
    pub fn accept(&self, wire: Socket) -> io::Result<Option<UnixStream>> {
        let mut wire = Handshake::new(wire);
        let open = read_frame(&mut wire)?;
        self.admit(open, wire.into_socket())
    }

    pub fn admit(&self, open: Open, mut wire: Socket) -> io::Result<Option<UnixStream>> {
        open.validate().map_err(invalid)?;
        let id = open.stream;
        let mut streams = lock(&self.0.streams);
        if open.resumes {
            let Some(mailbox) = streams.get(&id) else {
                wire.write_all(&Frame::Gone.encode())?;
                return Ok(None);
            };
            mailbox.resume(wire)?;
            return Ok(None);
        }

        if self.0.closed.load(Ordering::Acquire)
            || streams.len() >= self.0.limit
            || streams.contains_key(&id)
        {
            wire.write_all(&Frame::Gone.encode())?;
            return Ok(None);
        }

        let mailbox = Arc::new(Mailbox::create()?);
        let live = Arc::clone(&self.0);
        let used = Pump::spawn(wire, None, Arc::clone(&mailbox), move || {
            lock(&live.streams).remove(&id);
            live.ended.notify_all();
        })?;
        streams.insert(id, mailbox);
        Ok(Some(used))
    }

    // Ends the streams, whose sockets are closed already, once the other side has
    // read them.
    pub fn close(&self) {
        self.0.closed.store(true, Ordering::Release);
        let mut streams = lock(&self.0.streams);
        let deadline = Instant::now() + CLOSE_TIMEOUT;
        for mailbox in streams.values() {
            let _ = mailbox.close(deadline);
        }

        while !streams.is_empty() {
            streams = self
                .0
                .ended
                .wait(streams)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }
}

#[cfg(test)]
mod tests;
