use std::{
    io,
    os::fd::OwnedFd,
    sync::Arc,
    thread::{self, JoinHandle},
    time::Duration,
};

use capsid_protocol::forwarding::MAX_CONNECTIONS;
use capsid_relay::{Connections, Handshake, StopFlag, Streams, WORKER_STACK_BYTES};

use crate::{Error, Result, transport::Listener};

pub const ACCEPT_POLL: Duration = Duration::from_millis(10);

pub struct Server {
    name: &'static str,
    stop: StopFlag,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Server {
    pub fn start<H>(listener: Listener, name: &'static str, handler: H) -> Result<Self>
    where
        H: Fn(Handshake, StopFlag) -> Result<()> + Send + Sync + 'static,
    {
        let stop = StopFlag::default();
        let stopping = stop.clone();
        let handler = Arc::new(handler);
        let worker = thread::Builder::new()
            .name(name.into())
            .stack_size(WORKER_STACK_BYTES)
            .spawn(move || {
                // A connection that only says which stream it is for needs room
                // past the streams that are held: a new stream that finds them
                // full hears so at once, and one that resumes still gets in.
                let mut connections = Connections::new(2 * MAX_CONNECTIONS);
                let streams = Streams::new(MAX_CONNECTIONS);
                while !stopping.is_stopped() {
                    let Some(connection) = listener.accept_within(ACCEPT_POLL)? else {
                        continue;
                    };
                    let wire = connection.socket()?;
                    let streams = streams.clone();
                    let handler = Arc::clone(&handler);
                    connections.spawn(move |stop| {
                        // One that says nothing useful costs only itself.
                        if let Ok(Some(stream)) = streams.accept(wire) {
                            let _ = handler(Handshake::new(OwnedFd::from(stream).into()), stop);
                        }
                        Ok(())
                    })?;
                }

                drop(connections);
                streams.close();
                Ok(())
            })?;
        Ok(Self {
            name,
            stop,
            worker: Some(worker),
        })
    }

    pub fn stop(&self) {
        self.stop.stop();
    }

    pub fn check(&mut self) -> Result<()> {
        if self.stop.is_stopped() || !self.worker.as_ref().is_some_and(JoinHandle::is_finished) {
            return Ok(());
        }

        match self.worker.take().map(JoinHandle::join) {
            Some(Ok(Err(error))) => Err(error.into()),
            _ => Err(Error::internal(format!(
                "{} service stopped unexpectedly",
                self.name
            ))),
        }
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::Read as _,
        os::unix::net::UnixStream,
        sync::atomic::{AtomicUsize, Ordering},
        time::Instant,
    };

    use capsid_core::testing::Result;
    use capsid_protocol::boot::guest_socket;
    use socket2::Socket;

    use super::*;
    use crate::transport::Transport;

    const WAIT: Duration = Duration::from_secs(10);

    #[test]
    fn test_a_new_stream_past_the_limit_is_refused_at_once() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let transport = Transport::Unix(directory.path().to_owned());
        let held = Arc::new(AtomicUsize::new(0));
        let holding = Arc::clone(&held);
        let server = Server::start(transport.listen(1024)?, "test", move |_, stop| {
            holding.fetch_add(1, Ordering::AcqRel);
            while !stop.is_stopped() {
                thread::sleep(ACCEPT_POLL);
            }
            Ok(())
        })?;
        let path = guest_socket(directory.path(), 1024);
        let open = || -> Result<UnixStream> {
            let connect = {
                let path = path.clone();
                move || Ok(Socket::from(OwnedFd::from(UnixStream::connect(&path)?)))
            };
            Ok(capsid_relay::open(connect()?, connect)?)
        };

        let streams = (0..MAX_CONNECTIONS)
            .map(|_| open())
            .collect::<Result<Vec<_>>>()?;
        let started = Instant::now();
        while held.load(Ordering::Acquire) < MAX_CONNECTIONS {
            assert!(started.elapsed() < WAIT, "the streams weren't all held");
            thread::sleep(ACCEPT_POLL);
        }

        let mut refused = open()?;
        refused.set_read_timeout(Some(WAIT))?;
        let started = Instant::now();
        assert!(refused.read(&mut [0; 1]).is_ok_and(|count| count == 0));
        assert!(started.elapsed() < WAIT);
        drop(streams);
        drop(server);
        Ok(())
    }
}
