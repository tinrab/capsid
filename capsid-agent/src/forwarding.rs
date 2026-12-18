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
    guest, ports, read_frame, write_frame,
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
    server: Server,
}

impl Forwarding {
    pub(crate) fn start(
        transport: &Transport,
        ports: &[u16],
        attempt: AttemptId,
        carried: Carried,
    ) -> Result<Self> {
        let declared: BTreeSet<NonZeroU16> = ports
            .iter()
            .map(|&port| NonZeroU16::new(port).ok_or_else(|| Error::invalid("invalid TCP port")))
            .collect::<Result<_>>()?;
        if declared.len() > forwarding::MAX_PORTS {
            return Err(Error::invalid("too many declared TCP ports"));
        }

        let enabled = Arc::new(AtomicBool::new(false));
        let ready = Arc::new(AtomicBool::new(false));
        Ok(Self {
            enabled: Arc::clone(&enabled),
            ready: Arc::clone(&ready),
            server: Server::start(
                transport.listen(ports::FORWARDING)?,
                "tcp-forwarding",
                move |mut stream, stop| {
                    let open = || {
                        enabled.load(Ordering::Acquire)
                            && ready.load(Ordering::Acquire)
                            && !stop.is_stopped()
                    };
                    let request: Request = read_frame(&mut stream)?;
                    let _entered = carried.enter();
                    let target = if request.is_for(attempt) && admits(&declared, &request) && open()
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
                    write_frame(&mut stream, &Response::new(attempt, accepted))?;
                    if let Some(target) = target.filter(|_| accepted) {
                        target.set_nodelay(true)?;
                        capsid_relay::relay(target.into(), stream.into_socket(), stop)?;
                    }
                    Ok(())
                },
            )?,
        })
    }

    pub(crate) fn set_active(&self, active: bool) {
        if self.enabled.swap(active, Ordering::AcqRel) && !active {
            self.server.stop();
        }
    }

    // Readiness changes gate new handshakes. Only lifecycle stop tears down
    // the service and existing streams, so recovery can reopen publication.
    pub(crate) fn set_ready(&self, ready: bool) {
        self.ready.store(ready, Ordering::Release);
    }

    pub(crate) fn check(&mut self) -> Result<()> {
        self.server.check()
    }
}

// The guest API answers on its port as the sandbox itself, so nobody outside
// reaches it.
fn admits(declared: &BTreeSet<NonZeroU16>, request: &Request) -> bool {
    let attached = request.attached && request.port.get() != guest::LOOPBACK.port();
    attached || declared.contains(&request.port)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_only_an_attachment_reaches_an_undeclared_port() -> Result<()> {
        let port = |port: u16| NonZeroU16::new(port).ok_or_else(|| Error::invalid("zero port"));
        let declared = BTreeSet::from([port(8080)?]);
        let attempt = AttemptId::new();
        let cases = [
            (8080, true, true),
            (9090, false, true),
            (7377, false, false),
        ];
        for (number, routed, attached) in cases {
            let number = port(number)?;
            assert_eq!(
                admits(&declared, &Request::new(attempt, number)),
                routed,
                "{number}"
            );
            assert_eq!(
                admits(&declared, &Request::attached(attempt, number)),
                attached,
                "{number}"
            );
        }
        Ok(())
    }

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
