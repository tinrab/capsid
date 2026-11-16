use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use cell_relay::{Connections, Handshake, WORKER_STACK_BYTES};

use crate::{Error, Result, transport::Listener};

pub const ACCEPT_POLL: Duration = Duration::from_millis(10);

pub struct Server {
    name: &'static str,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Server {
    pub fn start<H>(listener: Listener, name: &'static str, handler: H) -> Result<Self>
    where
        H: Fn(Handshake, Arc<AtomicBool>) -> Result<()> + Send + Sync + 'static,
    {
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = Arc::clone(&stop);
        let handler = Arc::new(handler);
        let worker = thread::Builder::new()
            .name(name.into())
            .stack_size(WORKER_STACK_BYTES)
            .spawn(move || {
                let mut connections = Connections::default();
                while !stopping.load(Ordering::Acquire) {
                    if let Some(stream) = listener.accept_within(ACCEPT_POLL)? {
                        let handler = Arc::clone(&handler);
                        connections.spawn(move |stop| Ok(handler(stream.handshake()?, stop)?))?;
                    }
                }
                Ok(())
            })?;
        Ok(Self {
            name,
            stop,
            worker: Some(worker),
        })
    }

    pub fn stop(&self) {
        self.stop.store(true, Ordering::Release);
    }

    pub fn check(&mut self) -> Result<()> {
        if self.stop.load(Ordering::Acquire)
            || !self
                .worker
                .as_ref()
                .is_some_and(|worker| worker.is_finished())
        {
            return Ok(());
        }

        match self.worker.take().map(JoinHandle::join) {
            Some(Ok(Err(error))) => Err(error.into()),
            _ => Err(Error::Failed(format!(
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
