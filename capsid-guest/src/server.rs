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
                let mut connections = Connections::default();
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
