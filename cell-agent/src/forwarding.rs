//! Loopback-only forwarding to ports declared in trusted boot configuration.

use crate::transport::Transport;
use cell_protocol::{
    forwarding::{self, Connections, Handshake, Request, Response},
    read_frame, write_frame,
};
use std::{
    collections::BTreeSet,
    io,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    num::NonZeroU16,
    os::fd::AsFd,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

pub(crate) struct Forwarding {
    enabled: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<io::Result<()>>>,
}

impl Forwarding {
    pub fn start(transport: &Transport, ports: &[u16], attempt: String) -> io::Result<Self> {
        let ports: BTreeSet<NonZeroU16> = ports
            .iter()
            .map(|&port| NonZeroU16::new(port).ok_or_else(|| io::Error::other("invalid TCP port")))
            .collect::<io::Result<_>>()?;
        if ports.len() > forwarding::MAX_PORTS {
            return Err(io::Error::other("too many declared TCP ports"));
        }
        let enabled = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicBool::new(false));
        let stop = Arc::new(AtomicBool::new(false));
        let mut service = Self {
            enabled: Arc::clone(&enabled),
            ready: Arc::clone(&ready),
            stop: Arc::clone(&stop),
            worker: None,
        };
        if ports.is_empty() {
            return Ok(service);
        }
        let listener = transport.listen(forwarding::PORT)?;
        listener.set_nonblocking(true)?;
        let ports = Arc::new(ports);
        service.worker = Some(
            thread::Builder::new()
                .name("tcp-forwarding".into())
                .stack_size(256 * 1024)
                .spawn(move || {
                    let mut connections = Connections::default();
                    while !stop.load(Ordering::Acquire) {
                        match listener.accept() {
                            Ok(stream) => {
                                let enabled = Arc::clone(&enabled);
                                let ready = Arc::clone(&ready);
                                let ports = Arc::clone(&ports);
                                let attempt = attempt.clone();
                                connections.spawn(move |stop| {
                                    let mut stream =
                                        Handshake::new(stream.as_fd().try_clone_to_owned()?.into());
                                    let request: Request = read_frame(&mut stream)?;
                                    let permitted = request.version == forwarding::VERSION
                                        && request.attempt == attempt
                                        && ports.contains(&request.port)
                                        && enabled.load(Ordering::Acquire)
                                        && ready.load(Ordering::Acquire)
                                        && !stop.load(Ordering::Acquire);
                                    let target = if permitted {
                                        TcpStream::connect_timeout(
                                            &SocketAddr::from((
                                                Ipv4Addr::LOCALHOST,
                                                request.port.get(),
                                            )),
                                            stream.remaining()?,
                                        )
                                        .ok()
                                    } else {
                                        None
                                    };
                                    let accepted = target.is_some()
                                        && enabled.load(Ordering::Acquire)
                                        && ready.load(Ordering::Acquire)
                                        && !stop.load(Ordering::Acquire);
                                    write_frame(
                                        &mut stream,
                                        &Response {
                                            version: forwarding::VERSION,
                                            attempt,
                                            accepted,
                                        },
                                    )?;
                                    if let Some(target) = target.filter(|_| accepted) {
                                        target.set_nodelay(true)?;
                                        forwarding::relay(
                                            target.into(),
                                            stream.into_socket(),
                                            stop,
                                        )?;
                                    }
                                    Ok(())
                                })?;
                            }
                            Err(error)
                                if matches!(
                                    error.kind(),
                                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                                ) =>
                            {
                                thread::sleep(Duration::from_millis(10))
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Ok(())
                })?,
        );
        Ok(service)
    }

    pub fn set_active(&self, active: bool) {
        if self.enabled.swap(active, Ordering::AcqRel) && !active {
            self.stop.store(true, Ordering::Release);
        }
    }

    // Readiness changes gate new handshakes. Only lifecycle stop tears down
    // the service and existing streams, so recovery can reopen publication.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn check(&mut self) -> io::Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.is_finished())
            && !self.stop.load(Ordering::Acquire)
        {
            return self
                .worker
                .take()
                .ok_or_else(|| io::Error::other("missing forwarding service"))?
                .join()
                .map_err(|_| io::Error::other("forwarding service panicked"))?
                .and(Err(io::Error::other("forwarding service exited")));
        }
        Ok(())
    }
}

impl Drop for Forwarding {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}
