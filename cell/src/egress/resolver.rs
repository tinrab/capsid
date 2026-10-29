//! Controlled DNS and address-pinned connections for already authorized targets.
//!
//! The gateway owner must also install the node/namespace destination firewall:
//! userspace address checks cannot detect a subsequent host DNAT to a protected IP.

use std::collections::BTreeSet;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::time::Duration;

use hickory_resolver::TokioResolver;
use hickory_resolver::config::{LookupIpStrategy, NameServerConfig, ResolveHosts, ResolverConfig};
use hickory_resolver::net::NetError;
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use ipnet::Ipv4Net;
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

use super::NetworkOptions;
use super::access::Destination;

#[cfg(test)]
mod tests;

const MAX_LOOKUPS: usize = 8;
const MAX_ADDRESSES: usize = 16;
const DNS_DEADLINE: Duration = Duration::from_secs(3);
const CONNECT_DEADLINE: Duration = Duration::from_secs(3);

/// An address-pinned target. Only the resolver can construct its address list.
#[derive(Debug)]
pub struct Resolved {
    destination: Destination,
    addresses: Vec<SocketAddrV4>,
    protection_root: Option<PathBuf>,
}

impl Resolved {
    /// Original canonical authority, including the TLS identity for broker calls.
    pub fn destination(&self) -> &Destination {
        &self.destination
    }

    fn check_current_protection(&self) -> io::Result<()> {
        if let Some(root) = &self.protection_root {
            let protected = super::protection::read(root)?;
            if self
                .addresses
                .iter()
                .any(|address| protected.contains(address.ip()))
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "restricted protected destination denied",
                ));
            }
        }
        Ok(())
    }

    /// Connect only to previously validated addresses, without another resolution.
    /// The owner must additionally enforce its grant deadline and cancellation.
    pub async fn connect(&self) -> io::Result<TcpStream> {
        tokio::time::timeout(CONNECT_DEADLINE, async {
            let mut last_error = None;
            for address in &self.addresses {
                self.check_current_protection()?;
                // One unresponsive address cannot consume every fallback attempt.
                match tokio::time::timeout(Duration::from_secs(1), TcpStream::connect(*address))
                    .await
                {
                    Ok(Ok(stream)) => {
                        self.check_current_protection()?;
                        return Ok(stream);
                    }
                    Ok(Err(error)) => last_error = Some(error),
                    Err(_) => {
                        last_error = Some(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "restricted destination connection timed out",
                        ))
                    }
                }
            }
            Err(last_error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    "restricted destination has no addresses",
                )
            }))
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "restricted destination connection timed out",
            )
        })?
    }
}

/// Attempt-owned resolver with finite concurrency, cache, and query lifetimes.
/// Run it inside the gateway helper's owned runtime/process and network namespace.
pub struct Resolver {
    resolver: TokioResolver,
    slots: Semaphore,
    blocked: Vec<Ipv4Net>,
    protected: BTreeSet<Ipv4Addr>,
    protection_root: Option<PathBuf>,
}

impl Resolver {
    /// Use the node-selected upstream and actual node/control interface addresses.
    /// `node_addresses` must come from the trusted namespace/firewall setup owner.
    pub fn new(options: &NetworkOptions, node_addresses: &[Ipv4Addr]) -> io::Result<Self> {
        options.validate()?;
        if node_addresses.len() > 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "too many protected node addresses",
            ));
        }
        let protected = options
            .protected_addresses
            .iter()
            .chain(node_addresses)
            .copied()
            .collect();
        Self::build(SocketAddrV4::new(options.dns_upstream, 53), protected)
    }

    pub(crate) fn with_node_protection(mut self, root: &Path) -> io::Result<Self> {
        super::protection::read(root)?;
        self.protection_root = Some(root.to_owned());
        Ok(self)
    }

    fn build(upstream: SocketAddrV4, protected: BTreeSet<Ipv4Addr>) -> io::Result<Self> {
        let mut server = NameServerConfig::udp_and_tcp(IpAddr::V4(*upstream.ip()));
        for connection in &mut server.connections {
            connection.port = upstream.port();
        }
        let mut builder = TokioResolver::builder_with_config(
            ResolverConfig::from_name_servers(vec![server]),
            TokioRuntimeProvider::default(),
        );
        let options = builder.options_mut();
        options.timeout = Duration::from_secs(2);
        options.attempts = 1;
        options.cache_size = 64;
        options.use_hosts_file = ResolveHosts::Never;
        options.ip_strategy = LookupIpStrategy::Ipv4Only;
        options.num_concurrent_reqs = 1;
        options.max_active_requests = MAX_LOOKUPS;
        options.positive_max_ttl = Some(Duration::from_secs(30));
        options.negative_max_ttl = Some(Duration::from_secs(5));
        Ok(Self {
            resolver: builder.build().map_err(io::Error::other)?,
            slots: Semaphore::new(MAX_LOOKUPS),
            blocked: super::linux::blocked_networks()?,
            protected,
            protection_root: None,
        })
    }

    fn validate(
        &self,
        destination: &Destination,
        addresses: impl IntoIterator<Item = IpAddr>,
    ) -> io::Result<Resolved> {
        let current = self
            .protection_root
            .as_ref()
            .map(|root| super::protection::read(root))
            .transpose()?
            .unwrap_or_default();
        let mut checked = BTreeSet::new();
        for address in addresses {
            let IpAddr::V4(address) = address else {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "restricted IPv6 destination denied",
                ));
            };
            if self
                .blocked
                .iter()
                .any(|network| network.contains(&address))
                || self.protected.contains(&address)
                || current.contains(&address)
            {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "restricted protected destination denied",
                ));
            }
            checked.insert(SocketAddrV4::new(address, destination.port.get()));
            if checked.len() > MAX_ADDRESSES {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "too many restricted destination addresses",
                ));
            }
        }
        if checked.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "restricted destination has no IPv4 addresses",
            ));
        }
        Ok(Resolved {
            destination: destination.clone(),
            addresses: checked.into_iter().collect(),
            protection_root: self.protection_root.clone(),
        })
    }

    /// Resolve an already authorized authority, rejecting the complete mixed set
    /// if any selected address is protected. No host search or hosts file is used.
    pub async fn resolve(&self, destination: &Destination) -> io::Result<Resolved> {
        let _slot = self.slots.try_acquire().map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "restricted DNS capacity exhausted",
            )
        })?;
        let answers = tokio::time::timeout(
            DNS_DEADLINE,
            self.resolver
                .lookup_ip(format!("{}.", destination.host.as_str())),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "restricted DNS lookup timed out"))?
        .map_err(|error| {
            let (kind, message) = match error {
                NetError::Timeout => (io::ErrorKind::TimedOut, "restricted DNS lookup timed out"),
                NetError::Busy => (
                    io::ErrorKind::WouldBlock,
                    "restricted DNS capacity exhausted",
                ),
                _ => (
                    io::ErrorKind::AddrNotAvailable,
                    "restricted DNS lookup failed",
                ),
            };
            io::Error::new(kind, message)
        })?;
        self.validate(destination, answers.iter())
    }
}
