mod allowance;
mod certificates;
mod credential;
mod http;
mod metered;
mod places;
mod record;
mod tls;
mod upstream;

use std::{
    future, io,
    net::{Ipv4Addr, SocketAddrV4},
    num::NonZeroU16,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{Category, sync::lock};
use capsid_host::net::{self, Activity, ErrorLog, Tracked};
use capsid_model::{
    InstanceId, Validate as _,
    egress::{RefusalReason, host::Hostname},
};
use capsid_protocol::ContentDigest;
use nix::sys::socket::{getsockopt, sockopt::OriginalDst};
use serde::{Deserialize, Serialize};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;

use crate::{
    access::{Destination, Limits, Reach, Route},
    error::{Error, Result},
    gateway::{
        allowance::Allowance, certificates::Certificates, metered::Metered, places::Places,
        record::Record, tls::Connector,
    },
    lease::{Answer, Ask, Owner, Terms},
    names::Names,
    resolver::Resolver,
};

// Those that wait for a place among them.
const MAX_CONNECTIONS: usize = 1024;

// The address space of a helper.
pub const MEMORY_MIB: u64 = 512;

const LEASE_INTERVAL: Duration = Duration::from_secs(1);

const FIRST_LEASE_INTERVAL: Duration = Duration::from_millis(250);

// How long the terms hold while nobody answers.
const LEASE_TTL: Duration = Duration::from_mins(5);

const RETURN_TIMEOUT: Duration = Duration::from_millis(500);

// Whom a helper asks, and for whom.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub api_socket: PathBuf,

    pub owner: Owner,
}

pub trait Authority: Send + Sync + 'static {
    fn ask(&self, ask: Ask) -> impl Future<Output = Result<Answer>> + Send;
}

// Where a name leads that a program looks up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lookup {
    // To the gateway, which knows the name by this address.
    Gateway(Ipv4Addr),

    // To whatever the name's own servers say.
    Outside,

    Refused,
}

pub struct Gateway<A> {
    authority: A,

    resolver: Resolver,

    instance: InstanceId,

    terms: watch::Sender<Arc<Terms>>,

    names: Mutex<Names>,

    allowance: Arc<Allowance>,

    places: Places,

    record: Record,

    certificates: Certificates,

    connector: Connector,

    errors: ErrorLog,
}

impl<A: Authority> Gateway<A> {
    // Takes the first lease, without which there is no gateway. It waits for a
    // leader that is away for as long as the caller waits for the gateway.
    pub async fn create(authority: A, resolver: Resolver, owner: Owner) -> Result<Lease<A>> {
        let (version, terms) = loop {
            let ask = Ask::Lease {
                known: None,
                seen: None,
            };
            match authority.ask(ask).await {
                Ok(Answer::Lease {
                    version,
                    terms: Some(terms),
                    ..
                }) => break (version, terms),
                Ok(Answer::Ended) => return Err(Error::denied("the attempt has ended")),
                Ok(_) => return Err(Error::unexpected_reply("the egress authority")),
                Err(error) if matches!(error.category(), Category::Busy | Category::TimedOut) => {
                    time::sleep(FIRST_LEASE_INTERVAL).await;
                }
                Err(error) => return Err(error),
            }
        };
        let gateway = Arc::new(Self {
            authority,
            resolver,
            instance: owner.instance,
            terms: watch::Sender::new(Arc::new(Terms::closed())),
            names: Mutex::default(),
            allowance: Arc::default(),
            places: Places::default(),
            record: Record::default(),
            certificates: Certificates::default(),
            connector: Connector::default(),
            errors: ErrorLog::new("egress lease"),
        });
        gateway.install(*terms)?;
        Ok(Lease { gateway, version })
    }

    fn install(&self, terms: Terms) -> Result<()> {
        terms.policy.validate()?;
        {
            let mut names = lock(&self.names);
            for name in terms.policy.named_hosts() {
                names.address_of(&Hostname::create(name)?);
            }
        }

        self.allowance.follow(&terms.policy.limits);
        self.terms.send_replace(Arc::new(terms));
        self.places.recount();
        Ok(())
    }

    fn close(&self) {
        self.terms.send_replace(Arc::new(Terms::closed()));
    }

    fn terms(&self) -> Arc<Terms> {
        Arc::clone(&self.terms.borrow())
    }

    pub fn look_up(&self, name: &Hostname) -> Lookup {
        let terms = self.terms();
        if terms.policy.carries(name) {
            return lock(&self.names)
                .address_of(name)
                .map_or(Lookup::Refused, Lookup::Gateway);
        }

        if self.reaches_everything() {
            Lookup::Outside
        } else {
            Lookup::Refused
        }
    }

    // The certificate, in PEM, that programs meet at hosts with a secret.
    pub fn certificate(&self) -> Option<String> {
        self.terms().authority.clone()
    }

    pub fn reaches_everything(&self) -> bool {
        self.terms().policy.reach == Reach::Public
    }

    pub fn refuse_name(&self, name: &str) {
        self.record.refuse(name, None, RefusalReason::NotAllowed);
    }

    async fn accept(self: Arc<Self>, stream: TcpStream) -> Result<()> {
        let original = getsockopt(&stream, OriginalDst).map_err(io::Error::from)?;
        let address = SocketAddrV4::new(
            Ipv4Addr::from(original.sin_addr.s_addr.to_ne_bytes()),
            u16::from_be(original.sin_port),
        );
        match self.destination(address) {
            Ok(to) => self.carry(stream, to).await,
            Err(error) => {
                stream.set_zero_linger()?;
                Err(error)
            }
        }
    }

    fn destination(&self, address: SocketAddrV4) -> Result<Destination> {
        let port = NonZeroU16::new(address.port())
            .ok_or_else(|| Error::invalid("a connection names no port"))?;
        let host = lock(&self.names).name_at(*address.ip()).cloned();
        host.map(|host| Destination { host, port })
            .ok_or_else(|| Error::denied(format!("no name has the address {}", address.ip())))
    }

    // Carries one connection until it ends, or until the terms send it another
    // way than the one it took.
    async fn carry(self: Arc<Self>, stream: TcpStream, to: Destination) -> Result<()> {
        let mut terms = self.terms.subscribe();
        let current = Arc::clone(&terms.borrow_and_update());
        let route = current.policy.route(&to);
        if route == Route::Refused {
            self.record
                .refuse(to.host.as_str(), Some(to.port), RefusalReason::NotAllowed);
            stream.set_zero_linger()?;
            return Ok(());
        }

        let limits = &current.policy.limits;
        let activity = Activity::within(Duration::from_millis(limits.idle_ms));
        let traffic = self.record.traffic(&to);
        let stream = Tracked::new(
            Metered::new(stream, Arc::clone(&self.allowance), Arc::clone(&traffic)),
            activity.clone(),
        );
        let carrying = async {
            let _place = self.places.enter(|| self.concurrent()).await;
            traffic.connected();
            if route == Route::WithSecret {
                return http::serve(&self, stream, &to, &traffic).await;
            }

            self.pass(stream, &to, &traffic).await
        };
        tokio::select! {
            result = carrying => result,
            () = rerouted(&mut terms, &to, route) => Ok(()),
            () = activity.until_idle() => Ok(()),
            () = lifetime(limits) => Ok(()),
        }
    }

    fn concurrent(&self) -> usize {
        usize::from(self.terms.borrow().policy.limits.concurrent)
    }

    // Passes the bytes on as they are.
    async fn pass(
        &self,
        mut stream: Tracked<Metered<TcpStream>>,
        to: &Destination,
        traffic: &record::Counted,
    ) -> Result<()> {
        let opened = async {
            self.request(to, traffic).await?;
            self.dial(to).await
        };
        let mut upstream = match opened.await {
            Ok(upstream) => upstream,
            Err(error) => {
                stream.get_ref().get_ref().set_zero_linger()?;
                return Err(error);
            }
        };
        net::copy(&mut stream, &mut upstream).await?;
        Ok(())
    }

    // Counts one request, once the policy's limits leave one.
    async fn request(&self, to: &Destination, traffic: &record::Counted) -> Result<()> {
        if let Err(error) = self.allowance.request().await {
            self.record
                .refuse(to.host.as_str(), Some(to.port), RefusalReason::LimitReached);
            return Err(error);
        }

        traffic.requested();
        Ok(())
    }
}

// Ends once connections to `to` don't take `route` any more.
async fn rerouted(terms: &mut watch::Receiver<Arc<Terms>>, to: &Destination, route: Route) {
    // The gateway, which holds the sender, outlives its connections.
    let _ = terms
        .wait_for(|terms| terms.policy.route(to) != route)
        .await;
}

async fn lifetime(limits: &Limits) {
    match limits.lifetime_ms {
        Some(lifetime) => time::sleep(Duration::from_millis(lifetime)).await,
        None => future::pending().await,
    }
}

// A gateway with the version of the terms that it has.
pub struct Lease<A> {
    pub gateway: Arc<Gateway<A>>,

    version: ContentDigest,
}

impl<A: Authority> Lease<A> {
    pub async fn serve(self, listener: TcpListener, stop: CancellationToken) {
        let gateway = self.gateway;
        let connections = net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            stop,
            "egress connection failed",
            |stream| Arc::clone(&gateway).accept(stream),
        );
        tokio::select! {
            () = connections => {}
            () = gateway.renew(self.version) => {}
            () = gateway.allowance.supply(&gateway.authority) => {}
        }

        if let Some(rest) = gateway.allowance.rest() {
            // What doesn't arrive counts as used.
            let _ = time::timeout(RETURN_TIMEOUT, gateway.authority.ask(Ask::GiveBack(rest))).await;
        }
    }
}

impl<A: Authority> Gateway<A> {
    async fn renew(&self, version: ContentDigest) {
        let mut known = Some(version);
        // Nothing until the leader has a report, an empty one too: it learns from
        // one which terms the gateway has.
        let mut told = None;
        let mut answered_at = Instant::now();
        loop {
            time::sleep(LEASE_INTERVAL).await;
            let seen = self.record.seen();
            let ask = Ask::Lease {
                known: known.clone(),
                seen: (told.as_ref() != Some(&seen)).then(|| seen.clone()),
            };
            match self.authority.ask(ask).await {
                Ok(Answer::Lease {
                    version,
                    terms,
                    unseen,
                }) => {
                    told = (!unseen).then_some(seen);
                    answered_at = Instant::now();
                    match terms.map(|terms| self.install(*terms)) {
                        Some(Ok(())) => known = Some(version),
                        Some(Err(error)) => self.errors.report(&error),
                        None => {}
                    }
                }
                Ok(Answer::Ended) => {
                    known = None;
                    self.close();
                }
                Ok(_) => self
                    .errors
                    .report(&Error::unexpected_reply("the egress authority")),
                Err(error) => {
                    self.errors.report(&error);
                    if known.is_some() && answered_at.elapsed() > LEASE_TTL {
                        known = None;
                        self.close();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
