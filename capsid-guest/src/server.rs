use std::{
    io,
    os::fd::{AsFd as _, OwnedFd},
    sync::Arc,
    thread::{self, JoinHandle},
};

use capsid_core::{ErrorReport, diagnostic, thread::JoinExt as _};
use capsid_protocol::forwarding::MAX_CONNECTIONS;
use capsid_relay::{Connections, Handshake, StopFlag, Streams, WORKER_STACK_BYTES};
use rustix::{
    event::{EventfdFlags, eventfd},
    io::write,
};

use crate::{
    Acceptor, Error, Result,
    transport::{Listener, Wait},
};

pub struct Server {
    name: &'static str,

    stop: StopFlag,

    // Can be read once `stop` is set, which ends the wait for a connection.
    stopped: OwnedFd,

    worker: Option<JoinHandle<()>>,
}

impl Server {
    pub fn start<H>(mut listener: Listener, name: &'static str, handler: H) -> Result<Self>
    where
        H: Fn(Handshake, StopFlag) -> Result<()> + Send + Sync + 'static,
    {
        let stop = StopFlag::default();
        let stopping = stop.clone();
        let stopped =
            eventfd(0, EventfdFlags::CLOEXEC | EventfdFlags::NONBLOCK).map_err(io::Error::from)?;
        let end = stopped.try_clone()?;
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
                    let wait = Wait::Until(end.as_fd());
                    let served = serve_next(
                        name,
                        &mut listener,
                        wait,
                        &mut connections,
                        &streams,
                        &handler,
                    );
                    acceptor.admit(served);
                }

                drop(connections);
                streams.close();
            })?;
        Ok(Self {
            name,
            stop,
            stopped,
            worker: Some(worker),
        })
    }

    pub fn stop(&self) {
        self.stop.stop();
        let _ = write(&self.stopped, &1_u64.to_ne_bytes());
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
    listener: &mut Listener,
    wait: Wait<'_>,
    connections: &mut Connections,
    streams: &Streams,
    handler: &Arc<H>,
) -> io::Result<Option<()>>
where
    H: Fn(Handshake, StopFlag) -> Result<()> + Send + Sync + 'static,
{
    let Some(connection) = listener.accept(wait)? else {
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
