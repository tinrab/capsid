use std::{
    collections::BTreeSet,
    fmt,
    net::{IpAddr, Ipv4Addr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};

use capsid_host::with_deadline;
use hickory_resolver::{
    TokioResolver,
    config::{LookupIpStrategy, NameServerConfig, ResolveHosts, ResolverConfig},
    net::{NetError, runtime::TokioRuntimeProvider},
};
use ipnet::Ipv4Net;
use tokio::{net::TcpStream, sync::Semaphore};

use crate::{
    access::Destination,
    error::{Error, Result},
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

// Addresses protected now, read again before every screen and connection because they change
// while the gateway runs.
#[derive(Clone)]
pub struct LiveProtection(Arc<dyn Fn() -> Result<BTreeSet<Ipv4Addr>> + Send + Sync>);

impl LiveProtection {
    pub fn new(read: impl Fn() -> Result<BTreeSet<Ipv4Addr>> + Send + Sync + 'static) -> Self {
        Self(Arc::new(read))
    }

    fn current(&self) -> Result<BTreeSet<Ipv4Addr>> {
        (self.0)()
    }
}

impl fmt::Debug for LiveProtection {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LiveProtection")
    }
}

#[derive(Debug)]
pub struct Resolved {
    destination: Destination,
    addresses: Vec<SocketAddrV4>,
    protection: Option<LiveProtection>,
}

impl Resolved {
    pub fn destination(&self) -> &Destination {
        &self.destination
    }

    fn check_current_protection(&self) -> Result<()> {
        if let Some(protection) = &self.protection {
            let protected = protection.current()?;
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
        with_deadline(
            CONNECT_DEADLINE,
            "restricted destination connection",
            async {
                let mut last_error = None;
                for address in &self.addresses {
                    self.check_current_protection()?;
                    // One unresponsive address cannot consume every fallback attempt.
                    match tokio::time::timeout(ADDRESS_DEADLINE, TcpStream::connect(*address)).await
                    {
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
            },
        )
        .await?
    }
}

pub struct Resolver {
    resolver: TokioResolver,
    slots: Semaphore,
    blocked: Vec<Ipv4Net>,
    protected: BTreeSet<Ipv4Addr>,
    protection: Option<LiveProtection>,
}

impl Resolver {
    pub fn create(
        upstream: SocketAddrV4,
        blocked: Vec<Ipv4Net>,
        protected: BTreeSet<Ipv4Addr>,
    ) -> Result<Self> {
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
            blocked,
            protected,
            protection: None,
        })
    }

    pub fn with_live_protection(mut self, protection: LiveProtection) -> Result<Self> {
        protection.current()?;
        self.protection = Some(protection);
        Ok(self)
    }

    fn screen(
        &self,
        destination: &Destination,
        addresses: impl IntoIterator<Item = IpAddr>,
    ) -> Result<Resolved> {
        let current = self
            .protection
            .as_ref()
            .map(LiveProtection::current)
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
            protection: self.protection.clone(),
        })
    }

    pub async fn resolve(&self, destination: &Destination) -> Result<Resolved> {
        let _slot = self
            .slots
            .try_acquire()
            .map_err(|_| Error::busy("restricted DNS capacity exhausted"))?;
        let answers = with_deadline(
            DNS_DEADLINE,
            "restricted DNS lookup",
            self.resolver
                .lookup_ip(format!("{}.", destination.host.as_str())),
        )
        .await?
        .map_err(|error| match error {
            NetError::Timeout => Error::timed_out("restricted DNS lookup timed out"),
            NetError::Busy => Error::busy("restricted DNS capacity exhausted"),
            error => Error::internal("restricted DNS lookup failed").with_source(error),
        })?;
        self.screen(destination, answers.iter())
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
