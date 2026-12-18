use std::{
    collections::BTreeSet,
    net::{Ipv4Addr, SocketAddr, TcpStream},
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use capsid_guest::{Error, Result, Server, transport::Transport};
use capsid_protocol::{
    AttemptId,
    forwarding::{self, Request, Response},
    ports, read_frame, write_frame,
};

// The connections from outside the guest that are open now: through a
// published port, a private service, an edge, a port forward, or an SSH
// tunnel. Those between the guest's own programs, its health checks
// included, never pass here.
#[derive(Debug, Clone, Default)]
pub(crate) struct Carried(Arc<AtomicUsize>);

impl Carried {
    pub(crate) fn any(&self) -> bool {
        self.0.load(Ordering::Acquire) > 0
    }

    fn enter(&self) -> Entered {
        self.0.fetch_add(1, Ordering::AcqRel);
        Entered(self.clone())
    }
}

struct Entered(Carried);

impl Drop for Entered {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) struct Forwarding {
    enabled: Arc<AtomicBool>,
    ready: Arc<AtomicBool>,
    server: Option<Server>,
}

impl Forwarding {
    pub(crate) fn start(
        transport: &Transport,
        ports: &[u16],
        attempt: AttemptId,
        carried: Carried,
    ) -> Result<Self> {
        let ports: BTreeSet<NonZeroU16> = ports
            .iter()
            .map(|&port| NonZeroU16::new(port).ok_or_else(|| Error::invalid("invalid TCP port")))
            .collect::<Result<_>>()?;
        if ports.len() > forwarding::MAX_PORTS {
            return Err(Error::invalid("too many declared TCP ports"));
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
                        && !stop.is_stopped()
                };
                let request: Request = read_frame(&mut stream)?;
                let _entered = carried.enter();
                let target = if request.is_for(attempt) && ports.contains(&request.port) && open() {
                    TcpStream::connect_timeout(
                        &SocketAddr::from((Ipv4Addr::LOCALHOST, request.port.get())),
                        stream.remaining()?,
                    )
                    .ok()
                } else {
                    None
                };
                let accepted = target.is_some() && open();
                write_frame(&mut stream, &Response::new(attempt, accepted))?;
                if let Some(target) = target.filter(|_| accepted) {
                    target.set_nodelay(true)?;
                    capsid_relay::relay(target.into(), stream.into_socket(), stop)?;
                }
                Ok(())
            },
        )?);
        Ok(service)
    }

    pub(crate) fn set_active(&self, active: bool) {
        if self.enabled.swap(active, Ordering::AcqRel)
            && !active
            && let Some(server) = &self.server
        {
            server.stop();
        }
    }

    // Readiness changes gate new handshakes. Only lifecycle stop tears down
    // the service and existing streams, so recovery can reopen publication.
    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        match &mut self.server {
            Some(server) => server.check(),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_open_connections_count() {
        let carried = Carried::default();
        assert!(!carried.any());
        let first = carried.enter();
        let second = carried.clone().enter();
        drop(first);
        assert!(carried.any());
        drop(second);
        assert!(!carried.any());
    }
}
