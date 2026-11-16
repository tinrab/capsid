use std::{
    collections::BTreeSet,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use cell_guest::{Error, Result, Server, transport::Transport};
use cell_protocol::{
    forwarding::{self, Request, Response},
    ports, read_frame, write_frame,
};

pub(crate) struct Forwarding {
    enabled: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    server: Option<Server>,
}

impl Forwarding {
    pub fn start(transport: &Transport, ports: &[u16], attempt: String) -> Result<Self> {
        let ports: BTreeSet<NonZeroU16> = ports
            .iter()
            .map(|&port| NonZeroU16::new(port).ok_or(Error::Rejected("invalid TCP port")))
            .collect::<Result<_>>()?;
        if ports.len() > forwarding::MAX_PORTS {
            return Err(Error::Rejected("too many declared TCP ports"));
        }

        let enabled = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicBool::new(false));
        let mut service = Self {
            enabled: Arc::clone(&enabled),
            ready: Arc::clone(&ready),
            server: None,
        };
        if ports.is_empty() {
            return Ok(service);
        }

        let listener = transport.listen(ports::FORWARDING)?;
        service.server = Some(Server::start(
            listener,
            "tcp-forwarding",
            move |mut stream, stop| {
                let open = || {
                    enabled.load(Ordering::Acquire)
                        && ready.load(Ordering::Acquire)
                        && !stop.load(Ordering::Acquire)
                };
                let request: Request = read_frame(&mut stream)?;
                let target = if request.is_for(&attempt) && ports.contains(&request.port) && open()
                {
                    TcpStream::connect_timeout(
                        &SocketAddr::from((Ipv4Addr::LOCALHOST, request.port.get())),
                        stream.remaining()?,
                    )
                    .ok()
                } else {
                    None
                };
                let accepted = target.is_some() && open();
                write_frame(&mut stream, &Response::new(attempt.clone(), accepted))?;
                if let Some(target) = target.filter(|_| accepted) {
                    target.set_nodelay(true)?;
                    cell_relay::relay(target.into(), stream.into_socket(), stop)?;
                }
                Ok(())
            },
        )?);
        Ok(service)
    }

    pub fn set_active(&self, active: bool) {
        if self.enabled.swap(active, Ordering::AcqRel)
            && !active
            && let Some(server) = &self.server
        {
            server.stop();
        }
    }

    // Readiness changes gate new handshakes. Only lifecycle stop tears down
    // the service and existing streams, so recovery can reopen publication.
    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub fn check(&mut self) -> Result<()> {
        match &mut self.server {
            Some(server) => server.check(),
            None => Ok(()),
        }
    }
}
