use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use libp2p::{
    Multiaddr, PeerId, StreamProtocol, Swarm, core::transport::ListenerId, swarm::ConnectionId,
};
use serde::Serialize;
use tokio::io::AsyncWriteExt;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::config::Validated;
use crate::{Config, Error, Identity, Result, Stream};

mod driver;

/// Application validator. Runs in a bounded task set with a two-second deadline.
///
/// Validators must yield and avoid blocking executor threads. A valid peer signature
/// is checked by Gossipsub before this application-specific semantic check.
/// No validator means that all incoming application gossip is rejected.
pub type Validator =
    Arc<dyn Fn(GossipMessage) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

/// A signed gossip payload after protocol and network checks.
#[derive(Clone, Debug, Serialize)]
pub struct GossipMessage {
    /// Authenticated publisher, distinct from a forwarding peer.
    pub source: PeerId,
    /// Immediate peer that forwarded this message.
    pub via: PeerId,
    /// Configured application topic name.
    pub topic: String,
    /// Cryptographic message identifier, encoded as hexadecimal.
    pub id: String,
    /// Opaque bytes for application validation and processing.
    pub data: Vec<u8>,
}

/// Bounded application events. A lagging broadcast receiver receives `Lagged`.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    /// A message accepted by the application's validation hook.
    Gossip(GossipMessage),
    /// A connection or authorization failure without private data.
    Failure {
        /// Remote identity when known.
        peer: Option<PeerId>,
        /// Stable, finite counter category.
        category: crate::FailureKind,
        /// Bounded diagnostic reason without application bytes.
        reason: String,
    },
}

/// One established and authenticated connection.
#[derive(Clone, Debug, Serialize)]
pub struct Connection {
    /// Remote Noise identity.
    pub peer: PeerId,
    /// Captured direct or relay address.
    pub address: Multiaddr,
    /// Whether this actual connection traverses a circuit relay.
    pub relayed: bool,
    /// Whether Cell Identify confirmed the exact application network namespace.
    pub network_verified: bool,
}

/// One peer's current connection retry schedule.
#[derive(Clone, Debug, Serialize)]
pub struct RetryStatus {
    /// Configured remote identity.
    pub peer: PeerId,
    /// Delay before the next attempt.
    pub after_ms: u64,
}

/// A bounded snapshot. Contains no keys, credentials, or message payloads.
#[derive(Clone, Debug, Serialize)]
pub struct Status {
    /// Local identity, stable across process restarts.
    pub peer: PeerId,
    /// Unique runtime incarnation, distinct from peer identity.
    pub generation: Uuid,
    /// Application protocol domain.
    pub network: String,
    /// Optional management negotiation domain. Permissions still require role-specific checks.
    pub management: Option<crate::Management>,
    /// Actual bound listeners, including reserved relay addresses.
    pub listen: Vec<Multiaddr>,
    /// Explicitly configured external addresses.
    pub advertise: Vec<Multiaddr>,
    /// Configured remote identities and permissions.
    pub peers: Vec<crate::Peer>,
    /// Application protocol names offered by this runtime.
    pub protocols: BTreeSet<String>,
    /// Selected established connections.
    pub connections: Vec<Connection>,
    /// Relays with a confirmed client reservation.
    pub reservations: BTreeSet<PeerId>,
    /// Relay-server budgets, current reservations, circuit counts and transit I/O.
    pub relay_server: Option<crate::RelayStatus>,
    /// Current local gossip subscriptions.
    pub subscriptions: BTreeSet<String>,
    /// Failed connection retry schedules.
    pub retries: Vec<RetryStatus>,
    /// Configured resource budgets.
    pub limits: crate::Limits,
    /// Host memory promised to this runtime, derived from its configured limits.
    pub memory_reservation: crate::MemoryReservation,
    /// Last bounded failure category.
    pub last_error: Option<String>,
    /// Saturating counters for fixed categories, without payload or peer-indexed history.
    pub failures: BTreeMap<crate::FailureKind, u64>,
    /// Whether the runtime has stopped collecting network work.
    pub stopped: bool,
}

/// One inbound stream, already checked against explicit peer protocol permissions.
pub struct Incoming {
    /// Authenticated remote identity.
    pub peer: PeerId,
    /// Configured application protocol name.
    pub protocol: String,
    /// Whether this handler belongs to the separate management domain.
    pub management: bool,
    /// Leased binary stream.
    pub stream: Stream,
}

enum Command {
    Open {
        peer: PeerId,
        protocol: StreamProtocol,
        deadline: Instant,
        permit: crate::admission::Permits,
        priority: bool,
        reply: oneshot::Sender<Result<Stream>>,
    },
    Subscribe {
        topic: String,
        enabled: bool,
        reply: oneshot::Sender<Result<()>>,
    },
    Publish {
        topic: String,
        bytes: Vec<u8>,
        reply: oneshot::Sender<Result<()>>,
    },
    Revoke {
        peer: PeerId,
        reply: oneshot::Sender<Result<()>>,
    },
}

/// Cloneable bounded interface to one swarm. It does not own a detached event loop.
#[derive(Clone)]
pub struct Handle {
    config: Arc<Validated>,
    commands: mpsc::Sender<Command>,
    priority: mpsc::Sender<Command>,
    status: watch::Receiver<Status>,
    events: broadcast::Sender<Event>,
    pools: crate::admission::Pools,
    cancelled: CancellationToken,
    failures: Arc<crate::diagnostics::Counters>,
}

impl Handle {
    pub(crate) fn record_failure(&self, error: &Error) {
        self.failures.error(error);
    }
    pub(crate) fn configured_priority(&self) -> bool {
        self.config.config.has_priority()
    }
    pub(crate) fn priority_protocol(&self, protocol: &str) -> bool {
        self.config.config.priority(protocol)
    }

    /// Stop admissions and wake owned work. The runtime owner must still await `shutdown`.
    pub fn cancel(&self) {
        self.cancelled.cancel();
    }

    /// Most recent snapshot, excluding application payloads.
    pub fn status(&self) -> Status {
        let mut status = self.status.borrow().clone();
        status.failures = self.failures.snapshot();
        status
    }

    /// Number of leased streams and pending opens charged to this runtime.
    pub fn active_streams(&self) -> usize {
        self.pools.active()
    }

    /// Protected opens waiting for a stream permit. This queue is bounded by
    /// `management_streams` and cancellation removes a waiter immediately.
    pub fn waiting_control_opens(&self) -> usize {
        self.pools.waiting()
    }

    /// Subscribe to bounded events. Lag is explicit and does not stop the swarm.
    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

    /// Open one authorized stream. Never sends application bytes or replays a request.
    pub async fn open(&self, peer: PeerId, protocol: &str) -> Result<Stream> {
        let result = self.open_stream(peer, protocol).await;
        if let Err(error) = &result {
            self.failures.error(error);
        }
        result
    }

    async fn open_stream(&self, peer: PeerId, protocol: &str) -> Result<Stream> {
        if self.cancelled.is_cancelled() {
            return Err(Error::Closed);
        }
        let allowed = self.config.peers.get(&peer).ok_or(Error::Unauthorized)?;
        if !allowed.protocols.contains(protocol) {
            return Err(Error::Unauthorized);
        }
        let management = self.config.management_protocols.contains(protocol);
        let priority = self.config.config.priority(protocol);
        let protocol = self
            .config
            .protocols
            .get(protocol)
            .ok_or(Error::Unauthorized)?
            .clone();
        let deadline = Instant::now() + self.config.config.deadline();
        let permit = if priority {
            tokio::select! {
                () = self.cancelled.cancelled() => return Err(Error::Closed),
                result = self.pools.priority(deadline) => result?,
            }
        } else {
            self.pools.try_acquire(management, false)?
        };
        let (reply, response) = oneshot::channel();
        let command = Command::Open {
            peer,
            protocol,
            deadline,
            permit,
            priority,
            reply,
        };
        if management {
            self.priority
                .try_send(command)
                .map_err(|error| match error {
                    mpsc::error::TrySendError::Full(_) => Error::Overloaded,
                    mpsc::error::TrySendError::Closed(_) => Error::Closed,
                })?;
        } else {
            self.send(command)?;
        }
        tokio::time::timeout_at(deadline, response)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Closed)?
    }

    /// Send one binary request and read one response, without automatic retries.
    ///
    /// Any failure after dispatch begins is uncertain, including partial frame writes.
    pub async fn request(&self, peer: PeerId, protocol: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        if bytes.len() > self.config.config.limits.frame_bytes {
            self.failures.record(crate::FailureKind::Protocol);
            return Err(Error::Protocol("request exceeds frame limit"));
        }
        let mut stream = self.open(peer, protocol).await?;
        let response = async {
            stream.write_frame(bytes).await.map_err(Error::Uncertain)?;
            stream.shutdown().await.map_err(Error::Uncertain)?;
            stream.read_frame().await.map_err(Error::Uncertain)
        }
        .await;
        if let Err(error) = &response {
            self.failures.error(error);
        }
        response
    }

    /// Subscribe or unsubscribe from an explicitly allowed application topic.
    pub async fn subscribe(&self, topic: &str, enabled: bool) -> Result<()> {
        if !self.config.config.topics.contains(topic) {
            self.failures.record(crate::FailureKind::Authorization);
            return Err(Error::Unauthorized);
        }
        let (reply, response) = oneshot::channel();
        self.send(Command::Subscribe {
            topic: topic.into(),
            enabled,
            reply,
        })?;
        response.await.map_err(|_| Error::Closed)?
    }

    /// Publish one bounded message. Success means local acceptance, not durable delivery.
    pub async fn publish(&self, topic: &str, bytes: Vec<u8>) -> Result<()> {
        if !self.config.config.topics.contains(topic) {
            self.failures.record(crate::FailureKind::Authorization);
            return Err(Error::Unauthorized);
        }
        if bytes.len() > self.config.config.limits.gossip_bytes {
            self.failures.record(crate::FailureKind::Protocol);
            return Err(Error::Protocol("gossip payload exceeds limit"));
        }
        let (reply, response) = oneshot::channel();
        self.send(Command::Publish {
            topic: topic.into(),
            bytes,
            reply,
        })?;
        response.await.map_err(|_| Error::Closed)?
    }

    /// Revoke this process's connection permission and close its active peer streams.
    /// Persist updated configuration separately before restarting the runtime.
    pub async fn revoke(&self, peer: PeerId) -> Result<()> {
        let (reply, response) = oneshot::channel();
        self.priority
            .try_send(Command::Revoke { peer, reply })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Overloaded,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })?;
        response.await.map_err(|_| Error::Closed)?
    }

    fn send(&self, command: Command) -> Result<()> {
        self.commands
            .try_send(command)
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => Error::Overloaded,
                mpsc::error::TrySendError::Closed(_) => Error::Closed,
            })
    }
}

/// Owned swarm lifecycle. Drop cancels and aborts; `shutdown` also observes completion.
pub struct Runtime {
    handle: Handle,
    incoming: Option<mpsc::Receiver<Incoming>>,
    task: Option<JoinHandle<Result<()>>>,
}

impl Runtime {
    /// Validate configuration, register bounded protocol handlers, and start one swarm owner.
    /// Requires a Tokio runtime, but no controller, worker, or KVM access.
    pub fn start(identity: Identity, config: Config, validator: Option<Validator>) -> Result<Self> {
        let validated = Arc::new(config.validated()?);
        let peer = identity.peer_id();
        if validated.peers.contains_key(&peer) {
            return Err(Error::Configuration(
                "local identity cannot be a configured remote peer",
            ));
        }
        let cancelled = CancellationToken::new();
        let failures = Arc::new(crate::diagnostics::Counters::default());
        let relay_budget = validated
            .config
            .relay_server
            .as_ref()
            .map(|limits| Arc::new(crate::relay::Budget::new(limits)));
        let mut swarm = crate::behaviour::build(
            identity,
            &validated,
            cancelled.clone(),
            relay_budget.clone(),
        )?;
        for address in &validated.config.listen {
            swarm.listen_on(address.clone()).map_err(io::Error::other)?;
        }
        let limits = &validated.config.limits;
        let (command_tx, commands) = mpsc::channel(limits.commands);
        let (priority_tx, priority) = mpsc::channel(limits.management_streams);
        let (incoming_tx, incoming_rx) = mpsc::channel(limits.streams + limits.management_streams);
        let (events, _) = broadcast::channel(limits.events);
        let (status_tx, status) = watch::channel(Status {
            peer,
            generation: Uuid::new_v4(),
            network: validated.config.network.clone(),
            management: validated.config.management.clone(),
            listen: Vec::new(),
            advertise: validated.config.advertise.clone(),
            peers: validated.config.peers.clone(),
            protocols: validated.protocols.keys().cloned().collect(),
            connections: Vec::new(),
            reservations: BTreeSet::new(),
            relay_server: validated
                .config
                .relay_server
                .clone()
                .map(crate::RelayStatus::new),
            subscriptions: BTreeSet::new(),
            retries: Vec::new(),
            limits: limits.clone(),
            memory_reservation: crate::memory::reservation(&validated.config),
            last_error: None,
            failures: BTreeMap::new(),
            stopped: false,
        });
        let pools = crate::admission::Pools::new(&validated);
        let traffic = Arc::new(crate::traffic::Traffic::new(limits.bulk_bytes_per_second));
        let handle = Handle {
            config: Arc::clone(&validated),
            commands: command_tx,
            priority: priority_tx,
            status,
            events: events.clone(),
            pools: pools.clone(),
            cancelled: cancelled.clone(),
            failures: Arc::clone(&failures),
        };
        let relay_listeners = validated
            .config
            .relays
            .iter()
            .map(|address| {
                (
                    address.clone(),
                    RelayListener {
                        id: None,
                        retry: Retry::default(),
                    },
                )
            })
            .collect();
        let task = tokio::spawn(
            Driver {
                validated,
                swarm,
                commands,
                priority,
                incoming_tx,
                status: status_tx,
                events,
                pools,
                traffic,
                relay_budget,
                cancelled,
                failures,
                validator,
                opens: JoinSet::new(),
                validations: JoinSet::new(),
                connections: BTreeMap::new(),
                retries: BTreeMap::new(),
                relay_listeners,
                pending_opens: VecDeque::new(),
                rates: BTreeMap::new(),
                local_rate: Rate::default(),
            }
            .run(),
        );
        Ok(Self {
            handle,
            incoming: Some(incoming_rx),
            task: Some(task),
        })
    }

    /// Access the same connection manager from an application or host role.
    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }

    /// Transfer the single bounded incoming queue to an application handler owner.
    pub fn take_incoming(&mut self) -> Result<mpsc::Receiver<Incoming>> {
        self.incoming
            .take()
            .ok_or(Error::Protocol("incoming handler already taken"))
    }

    /// Stop admissions, cancel streams and handlers, and observe the swarm task's exit.
    pub async fn shutdown(mut self) -> Result<()> {
        self.handle.cancelled.cancel();
        if let Some(task) = self.task.take() {
            task.await.map_err(io::Error::other)??;
        }
        Ok(())
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.handle.cancelled.cancel();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}

struct Rate {
    since: Instant,
    count: u32,
}

impl Rate {
    fn accept(&mut self, maximum: u32) -> bool {
        if self.since.elapsed() >= Duration::from_secs(1) {
            self.since = Instant::now();
            self.count = 0;
        }
        if self.count >= maximum {
            return false;
        }
        self.count += 1;
        true
    }
}

impl Default for Rate {
    fn default() -> Self {
        Self {
            since: Instant::now(),
            count: 0,
        }
    }
}

struct Retry {
    next: Instant,
    delay: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            next: Instant::now(),
            delay: Duration::from_secs(1),
        }
    }
}

impl Retry {
    fn failed(&mut self) {
        self.next = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(Duration::from_secs(30));
    }
}

struct RelayListener {
    id: Option<ListenerId>,
    retry: Retry,
}

struct Validation {
    message: GossipMessage,
    id: libp2p::gossipsub::MessageId,
    via: PeerId,
    accepted: bool,
}

struct Driver {
    validated: Arc<Validated>,
    swarm: Swarm<crate::behaviour::Behaviour>,
    commands: mpsc::Receiver<Command>,
    priority: mpsc::Receiver<Command>,
    incoming_tx: mpsc::Sender<Incoming>,
    status: watch::Sender<Status>,
    events: broadcast::Sender<Event>,
    pools: crate::admission::Pools,
    traffic: Arc<crate::traffic::Traffic>,
    relay_budget: Option<Arc<crate::relay::Budget>>,
    cancelled: CancellationToken,
    failures: Arc<crate::diagnostics::Counters>,
    validator: Option<Validator>,
    opens: JoinSet<()>,
    validations: JoinSet<Validation>,
    connections: BTreeMap<ConnectionId, Connection>,
    retries: BTreeMap<PeerId, Retry>,
    relay_listeners: BTreeMap<Multiaddr, RelayListener>,
    pending_opens: VecDeque<PendingOpen>,
    rates: BTreeMap<PeerId, Rate>,
    local_rate: Rate,
}

struct PendingOpen {
    peer: PeerId,
    protocol: StreamProtocol,
    deadline: Instant,
    permit: crate::admission::Permits,
    priority: bool,
    reply: oneshot::Sender<Result<Stream>>,
}
