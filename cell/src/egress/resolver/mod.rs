use std::{
    collections::BTreeSet,
    net::{IpAddr, Ipv4Addr, SocketAddrV4},
    path::{Path, PathBuf},
    time::Duration,
};

use hickory_resolver::{
    TokioResolver,
    config::{LookupIpStrategy, NameServerConfig, ResolveHosts, ResolverConfig},
    net::{NetError, runtime::TokioRuntimeProvider},
};
use ipnet::Ipv4Net;
use tokio::{net::TcpStream, sync::Semaphore};

use super::access::Destination;
use crate::{
    error::{Error, Result},
    netns::{self, NetworkOptions, protection},
};

const MAX_LOOKUPS: usize = 8;
const MAX_ADDRESSES: usize = 16;
const DNS_DEADLINE: Duration = Duration::from_secs(3);
const CONNECT_DEADLINE: Duration = Duration::from_secs(3);
const ADDRESS_DEADLINE: Duration = Duration::from_secs(1);
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
const CACHE_SIZE: u64 = 64;
const MAX_POSITIVE_TTL: Duration = Duration::from_secs(30);
const MAX_NEGATIVE_TTL: Duration = Duration::from_secs(5);
const MAX_NODE_ADDRESSES: usize = 1024;
const DNS_PORT: u16 = 53;

#[derive(Debug)]
pub struct Resolved {
    destination: Destination,
    addresses: Vec<SocketAddrV4>,
    protection_root: Option<PathBuf>,
}

impl Resolved {
    pub fn destination(&self) -> &Destination {
        &self.destination
    }

    fn check_current_protection(&self) -> Result<()> {
        if let Some(root) = &self.protection_root {
            let protected = protection::read(root)?;
            if self
                .addresses
                .iter()
                .any(|address| protected.contains(address.ip()))
            {
                return Err(denied());
            }
        }
        Ok(())
    }

    pub async fn connect(&self) -> Result<TcpStream> {
        tokio::time::timeout(CONNECT_DEADLINE, async {
            let mut last_error = None;
            for address in &self.addresses {
                self.check_current_protection()?;
                // One unresponsive address cannot consume every fallback attempt.
                match tokio::time::timeout(ADDRESS_DEADLINE, TcpStream::connect(*address)).await {
                    Ok(Ok(stream)) => {
                        self.check_current_protection()?;
                        return Ok(stream);
                    }
                    Ok(Err(error)) => last_error = Some(error.into()),
                    Err(_) => last_error = Some(connect_timed_out()),
                }
            }
            Err(last_error
                .unwrap_or_else(|| Error::internal("restricted destination has no addresses")))
        })
        .await
        .map_err(|_| connect_timed_out())?
    }
}

pub struct Resolver {
    resolver: TokioResolver,
    slots: Semaphore,
    blocked: Vec<Ipv4Net>,
    protected: BTreeSet<Ipv4Addr>,
    protection_root: Option<PathBuf>,
}

impl Resolver {
    pub fn create(options: &NetworkOptions, node_addresses: &[Ipv4Addr]) -> Result<Self> {
        options.validate()?;
        if node_addresses.len() > MAX_NODE_ADDRESSES {
            return Err(Error::invalid("too many protected node addresses"));
        }

        let protected = options
            .protected_addresses
            .iter()
            .chain(node_addresses)
            .copied()
            .collect();
        Self::build(SocketAddrV4::new(options.dns_upstream, DNS_PORT), protected)
    }

    pub(crate) fn with_node_protection(mut self, root: &Path) -> Result<Self> {
        protection::read(root)?;
        self.protection_root = Some(root.to_owned());
        Ok(self)
    }

    pub(crate) fn build(upstream: SocketAddrV4, protected: BTreeSet<Ipv4Addr>) -> Result<Self> {
        let mut server = NameServerConfig::udp_and_tcp(IpAddr::V4(*upstream.ip()));
        for connection in &mut server.connections {
            connection.port = upstream.port();
        }

        let mut builder = TokioResolver::builder_with_config(
            ResolverConfig::from_name_servers(vec![server]),
            TokioRuntimeProvider::default(),
        );
        let options = builder.options_mut();
        options.timeout = LOOKUP_TIMEOUT;
        options.attempts = 1;
        options.cache_size = CACHE_SIZE;
        options.use_hosts_file = ResolveHosts::Never;
        options.ip_strategy = LookupIpStrategy::Ipv4Only;
        options.num_concurrent_reqs = 1;
        options.max_active_requests = MAX_LOOKUPS;
        options.positive_max_ttl = Some(MAX_POSITIVE_TTL);
        options.negative_max_ttl = Some(MAX_NEGATIVE_TTL);
        Ok(Self {
            resolver: builder.build().map_err(|error| {
                Error::internal("restricted DNS resolver configuration failed").with_source(error)
            })?,
            slots: Semaphore::new(MAX_LOOKUPS),
            blocked: netns::blocked_networks()?,
            protected,
            protection_root: None,
        })
    }

    fn validate(
        &self,
        destination: &Destination,
        addresses: impl IntoIterator<Item = IpAddr>,
    ) -> Result<Resolved> {
        let current = self
            .protection_root
            .as_ref()
            .map(|root| protection::read(root))
            .transpose()?
            .unwrap_or_default();
        let mut checked = BTreeSet::new();
        for address in addresses {
            let IpAddr::V4(address) = address else {
                return Err(Error::denied("restricted IPv6 destination denied"));
            };
            if self
                .blocked
                .iter()
                .any(|network| network.contains(&address))
                || self.protected.contains(&address)
                || current.contains(&address)
            {
                return Err(denied());
            }

            checked.insert(SocketAddrV4::new(address, destination.port.get()));
            if checked.len() > MAX_ADDRESSES {
                return Err(Error::invalid("too many restricted destination addresses"));
            }
        }

        if checked.is_empty() {
            return Err(Error::internal(
                "restricted destination has no IPv4 addresses",
            ));
        }
        Ok(Resolved {
            destination: destination.clone(),
            addresses: checked.into_iter().collect(),
            protection_root: self.protection_root.clone(),
        })
    }

    pub async fn resolve(&self, destination: &Destination) -> Result<Resolved> {
        let _slot = self
            .slots
            .try_acquire()
            .map_err(|_| Error::busy("restricted DNS capacity exhausted"))?;
        let answers = tokio::time::timeout(
            DNS_DEADLINE,
            self.resolver
                .lookup_ip(format!("{}.", destination.host.as_str())),
        )
        .await
        .map_err(|_| Error::timed_out("restricted DNS lookup timed out"))?
        .map_err(|error| match error {
            NetError::Timeout => Error::timed_out("restricted DNS lookup timed out"),
            NetError::Busy => Error::busy("restricted DNS capacity exhausted"),
            error => Error::internal("restricted DNS lookup failed").with_source(error),
        })?;
        self.validate(destination, answers.iter())
    }
}

fn denied() -> Error {
    Error::denied("restricted protected destination denied")
}

fn connect_timed_out() -> Error {
    Error::timed_out("restricted destination connection timed out")
}

#[cfg(test)]
mod tests;
