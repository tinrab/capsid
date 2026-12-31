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
    convert::Infallible,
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
    access::{Destination, Limits, Reach, Route, Via},
    error::{Error, Result},
    gateway::{
        allowance::Allowance,
        certificates::Certificates,
        metered::Metered,
        places::Places,
        record::{Record, Tally},
        tls::Connector,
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

// Nobody to ask, where no gateway is.
impl Authority for Infallible {
    async fn ask(&self, _ask: Ask) -> Result<Answer> {
        match *self {}
    }
}

// Where a name leads that a program looks up.
pub(crate) enum Lookup {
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

    // That of the terms, unless they ended.
    version: Mutex<Option<ContentDigest>>,

    names: Mutex<Names>,

    allowance: Arc<Allowance>,

    places: Places,

    record: Arc<Record>,

    certificates: Certificates,

    connector: Connector,

    errors: ErrorLog,
}

impl<A: Authority> Gateway<A> {
    // Takes the first lease, without which there is no gateway. It waits for a
    // leader that is away for as long as the caller waits for the gateway.
    pub async fn create(authority: A, resolver: Resolver, owner: Owner) -> Result<Arc<Self>> {
        let errors = ErrorLog::new("egress lease");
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
                Err(error) if error.category() == Category::PermissionDenied => return Err(error),
                Err(error) => errors.report(&error),
            }

            time::sleep(FIRST_LEASE_INTERVAL).await;
        };
        let gateway = Arc::new(Self {
            authority,
            resolver,
            instance: owner.instance,
            terms: watch::Sender::new(Arc::new(Terms::closed())),
            version: Mutex::default(),
            names: Mutex::default(),
            allowance: Arc::default(),
            places: Places::default(),
            record: Arc::default(),
            certificates: Certificates::default(),
            connector: Connector::default(),
            errors,
        });
        gateway.install(version, *terms)?;
        Ok(gateway)
    }

    pub async fn serve(self: Arc<Self>, listener: TcpListener, stop: CancellationToken) {
        let connections = net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            stop,
            "egress connection failed",
            |stream| Arc::clone(&self).accept(stream),
        );
        tokio::select! {
            () = connections => {}
            () = self.renew() => {}
            () = self.allowance.supply(&self.authority) => {}
        }

        if let Some(rest) = self.allowance.rest() {
            // What doesn't arrive counts as used.
            let _ = time::timeout(RETURN_TIMEOUT, self.authority.ask(Ask::GiveBack(rest))).await;
        }
    }

    async fn renew(&self) {
        // Nothing until the leader has a report, an empty one too: it learns from
        // one which terms the gateway has.
        let mut told = None;
        let mut answered_at = Instant::now();
        loop {
            time::sleep(LEASE_INTERVAL).await;
            let seen = self.record.seen();
            let ask = Ask::Lease {
                known: lock(&self.version).clone(),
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
                    if let Some(terms) = terms
                        && let Err(error) = self.install(version, *terms)
                    {
                        self.errors.report(&error);
                    }
                }
                Ok(Answer::Ended) => self.close(),
                Ok(_) => self
                    .errors
                    .report(&Error::unexpected_reply("the egress authority")),
                Err(error) => {
                    self.errors.report(&error);
                    if answered_at.elapsed() > LEASE_TTL {
                        self.close();
                    }
                }
            }
        }
    }

    fn install(&self, version: ContentDigest, terms: Terms) -> Result<()> {
        terms.policy.validate()?;
        {
            let mut names = lock(&self.names);
            for name in terms.policy.named_hosts() {
                names.address_of(&Hostname::create(name)?);
            }
        }

        self.allowance.follow(&terms.policy.limits);
        self.terms.send_replace(Arc::new(terms));
        *lock(&self.version) = Some(version);
        self.places.recount();
        Ok(())
    }

    fn close(&self) {
        if lock(&self.version).take().is_some() {
            self.terms.send_replace(Arc::new(Terms::closed()));
        }
    }

    fn terms(&self) -> Arc<Terms> {
        Arc::clone(&self.terms.borrow())
    }

    pub(crate) fn look_up(&self, name: &Hostname) -> Lookup {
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

    pub(crate) fn reaches_everything(&self) -> bool {
        self.terms().policy.reach == Reach::Public
    }

    pub(crate) fn refuse_name(&self, name: &str) {
        self.record.refuse_name(name);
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
    // way than the one it took. Another value of a secret doesn't end it.
    async fn carry(self: Arc<Self>, stream: TcpStream, to: Destination) -> Result<()> {
        let mut terms = self.terms.subscribe();
        let current = Arc::clone(&terms.borrow_and_update());
        let Some(route) = current.policy.route(&to) else {
            self.record.refuse_at(&to, RefusalReason::NotAllowed);
            stream.set_zero_linger()?;
            return Ok(());
        };

        let limits = &current.policy.limits;
        let activity = Activity::within(Duration::from_millis(limits.idle_ms));
        let tally = self.record.tally(&to);
        let stream = Tracked::new(
            Metered::new(stream, Arc::clone(&self.allowance), tally.clone()),
            activity.clone(),
        );
        let carrying = async {
            let _place = self.places.enter(|| self.concurrent()).await;
            tally.connected();
            match &route {
                Route::Through(via) => self.pass(stream, &to, *via, &tally).await,
                Route::WithSecret(_) => http::serve(&self, stream, &to, &tally).await,
            }
        };
        tokio::select! {
            result = carrying => result,
            () = rerouted(&mut terms, &to, &route) => Ok(()),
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
        via: Option<&Via>,
        tally: &Tally,
    ) -> Result<()> {
        let opened = async {
            self.request(tally).await?;
            match via {
                Some(via) => self.reach_through(via, to).await,
                None => self.reach(to).await,
            }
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
    async fn request(&self, tally: &Tally) -> Result<()> {
        self.allowance
            .request()
            .await
            .inspect_err(|_| tally.refused(RefusalReason::LimitReached))?;
        tally.requested();
        Ok(())
    }
}

// Ends once connections to `to` don't take `route` any more.
async fn rerouted(terms: &mut watch::Receiver<Arc<Terms>>, to: &Destination, route: &Route<'_>) {
    // The gateway, which holds the sender, outlives its connections.
    let _ = terms
        .wait_for(|terms| terms.policy.route(to).as_ref() != Some(route))
        .await;
}

async fn lifetime(limits: &Limits) {
    match limits.lifetime_ms {
        Some(lifetime) => time::sleep(Duration::from_millis(lifetime)).await,
        None => future::pending().await,
    }
}

#[cfg(test)]
mod tests;
