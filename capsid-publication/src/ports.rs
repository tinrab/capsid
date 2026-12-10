use std::collections::BTreeMap;

use capsid_error::Result;
use capsid_model::{
    AttemptId, PublishedPort,
    publication::{Admission, Http, HttpInspection, Tcp},
};

use crate::{http::HttpPorts, routing::Routing, tcp::TcpPorts};

// A service's listeners, on the leader's host or at a proxy.
pub enum ServicePorts {
    Tcp(TcpPorts),
    Http(HttpPorts),
}

pub struct Counts {
    pub waiting: u32,
    pub active: BTreeMap<AttemptId, u32>,
    pub http: Option<HttpInspection>,
}

impl ServicePorts {
    pub fn bind(
        ports: &[PublishedPort],
        http: Option<&Http>,
        tcp: &Tcp,
        routing: Routing,
    ) -> Result<Self> {
        if let Some(limits) = http {
            return Ok(Self::Http(HttpPorts::bind(ports, limits, routing)?));
        }

        let mut ports = TcpPorts::bind(ports)?.limited(tcp)?;
        ports.start_routed(routing)?;
        Ok(Self::Tcp(ports))
    }

    pub fn admit(&self, admission: &Admission) {
        match self {
            Self::Tcp(ports) => ports.admit(admission),
            Self::Http(ports) => ports.admit(admission),
        }
    }

    // Fails once a listener has ended.
    pub fn counts(&mut self) -> Result<Counts> {
        match self {
            Self::Tcp(ports) => {
                ports.check()?;
                let (waiting, active) = ports.load();
                Ok(Counts {
                    waiting,
                    active,
                    http: None,
                })
            }
            Self::Http(ports) => {
                ports.check()?;
                let sample = ports.snapshot();
                Ok(Counts {
                    waiting: sample.waiting,
                    active: sample.active.clone(),
                    http: Some(sample),
                })
            }
        }
    }
}
