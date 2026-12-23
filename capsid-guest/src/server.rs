use std::{
    io,
    os::fd::OwnedFd,
    sync::Arc,
    thread::{self, JoinHandle},
};

use capsid_core::{ErrorReport, diagnostic, thread::JoinExt as _};
use capsid_protocol::forwarding::MAX_CONNECTIONS;
use capsid_relay::{Connections, Handshake, StopFlag, Streams, WORKER_STACK_BYTES};

use crate::{ACCEPT_INTERVAL, Acceptor, Error, Result, transport::Listener};

pub struct Server {
    name: &'static str,

    stop: StopFlag,

    worker: Option<JoinHandle<()>>,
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
                let mut acceptor = Acceptor::new(name);
                // Each held stream keeps a job while its handler runs, so the jobs
                // have room past the stream limit for connections that only name
                // their stream: a new one past the limit hears so at once, and one
                // that resumes still gets in.
                let mut connections = Connections::new(2 * MAX_CONNECTIONS);
                let streams = Streams::new(MAX_CONNECTIONS);
                while !stopping.is_stopped() {
                    let served = serve_next(name, &listener, &mut connections, &streams, &handler);
                    acceptor.admit(served);
                }

                drop(connections);
                streams.close();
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

        if let Some(worker) = self.worker.take() {
            worker.join_named(self.name)?;
        }

        Err(Error::internal(format!(
            "{} service stopped unexpectedly",
            self.name
        )))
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

// Accepts one connection, if one comes in time, and serves its stream in a job.
fn serve_next<H>(
    name: &'static str,
    listener: &Listener,
    connections: &mut Connections,
    streams: &Streams,
    handler: &Arc<H>,
) -> io::Result<Option<()>>
where
    H: Fn(Handshake, StopFlag) -> Result<()> + Send + Sync + 'static,
{
    let Some(connection) = listener.accept_within(ACCEPT_INTERVAL)? else {
        return Ok(None);
    };
    let wire = connection.socket()?;
    let streams = streams.clone();
    let handler = Arc::clone(handler);
    connections.spawn(move |stop| {
        // One that says nothing useful costs only itself.
        if let Ok(Some(stream)) = streams.accept(wire)
            && let Err(error) = handler(Handshake::new(OwnedFd::from(stream).into()), stop.clone())
            && !stop.is_stopped()
        {
            diagnostic::warning!("{name}: {}", error.report());
        }
        Ok(())
    })?;
    Ok(Some(()))
}

#[cfg(test)]
mod tests {
    use std::{
        io::Read as _,
        os::unix::net::UnixStream,
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    use capsid_core::{poll_until, testing::Result};
    use capsid_protocol::boot::guest_socket;
    use socket2::Socket;

    use super::*;
    use crate::transport::Transport;

    const TEST_TIMEOUT: Duration = Duration::from_secs(10);

    #[test]
    fn test_a_new_stream_past_the_limit_is_refused_at_once() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let transport = Transport::Unix(directory.path().to_owned());
        let held = Arc::new(AtomicUsize::new(0));
        let holding = Arc::clone(&held);
        let _server = Server::start(transport.listen(1024)?, "test", move |_, stop| {
            holding.fetch_add(1, Ordering::AcqRel);
            while !stop.is_stopped() {
                thread::sleep(ACCEPT_INTERVAL);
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

        let _streams = (0..MAX_CONNECTIONS)
            .map(|_| open())
            .collect::<Result<Vec<_>>>()?;
        let all_held = poll_until(TEST_TIMEOUT, ACCEPT_INTERVAL, || {
            Ok::<_, Error>((held.load(Ordering::Acquire) == MAX_CONNECTIONS).then_some(()))
        })?;
        assert!(all_held.is_some(), "the streams weren't all held");

        let mut refused = open()?;
        refused.set_read_timeout(Some(TEST_TIMEOUT))?;
        assert_eq!(refused.read(&mut [0; 1])?, 0);
        Ok(())
    }
}
