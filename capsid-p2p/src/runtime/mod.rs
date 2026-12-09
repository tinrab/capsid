mod driver;

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use libp2p::core::transport::ListenerId;
use libp2p::{Multiaddr, PeerId, StreamProtocol, Swarm, gossipsub::MessageId, swarm::ConnectionId};
use serde::{Deserialize, Serialize};
use tokio::{
    io::AsyncWriteExt,
    sync::{broadcast, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{self, Instant},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    Config, Error, FailureKind, Identity, Limits, Management, MemoryReservation, Peer, RelayStatus,
    Result, Stream,
    admission::{Permits, Pools},
    behaviour::{self, Behaviour},
    config::{StreamClass, Validated},
    diagnostics::Counters,
    memory,
    relay::Budget,
    traffic::Traffic,
};

const RATE_WINDOW: Duration = Duration::from_secs(1);

const FIRST_RETRY: Duration = Duration::from_secs(1);

const MAX_RETRY: Duration = Duration::from_secs(30);

pub type Validator =
    Arc<dyn Fn(GossipMessage) -> Pin<Box<dyn Future<Output = bool> + Send>> + Send + Sync>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GossipMessage {
    pub source: PeerId,

    pub via: PeerId,

    pub topic: String,

    pub id: String,

    #[serde(with = "capsid_core::encoding")]
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Gossip(GossipMessage),

    Failure {
        peer: Option<PeerId>,

        category: FailureKind,

        reason: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Connection {
    pub peer: PeerId,

    pub address: Multiaddr,

    pub relayed: bool,

    pub network_verified: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryStatus {
    pub peer: PeerId,

    pub after_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Status {
    pub peer: PeerId,

    pub generation: Uuid,

    pub network: String,

    pub management: Option<Management>,

    pub listen: Vec<Multiaddr>,

    pub advertise: Vec<Multiaddr>,

    pub peers: Vec<Peer>,

    pub protocols: BTreeSet<String>,

    pub connections: Vec<Connection>,

    pub reservations: BTreeSet<PeerId>,

    pub relay_server: Option<RelayStatus>,

    pub subscriptions: BTreeSet<String>,

    pub retries: Vec<RetryStatus>,

    pub limits: Limits,

    pub memory_reservation: MemoryReservation,

    pub last_error: Option<String>,

    pub failures: BTreeMap<FailureKind, u64>,

    pub stopped: bool,
}

impl Status {
    fn initial(peer: PeerId, validated: &Validated) -> Self {
        let config = &validated.config;
        Self {
            peer,
            generation: Uuid::new_v4(),
            network: config.network.clone(),
            management: config.management.clone(),
            listen: Vec::new(),
            advertise: config.advertise.clone(),
            peers: config.peers.clone(),
            protocols: validated.protocols.keys().cloned().collect(),
            connections: Vec::new(),
            reservations: BTreeSet::new(),
            relay_server: config.relay_server.clone().map(RelayStatus::new),
            subscriptions: BTreeSet::new(),
            retries: Vec::new(),
            limits: config.limits.clone(),
            memory_reservation: memory::reservation(config),
            last_error: None,
            failures: BTreeMap::new(),
            stopped: false,
        }
    }
}

pub struct Incoming {
    pub peer: PeerId,

    pub protocol: String,

    pub management: bool,

    pub stream: Stream,
}

enum Command {
    Open {
        peer: PeerId,
        protocol: StreamProtocol,
        deadline: Instant,
        permit: Permits,
        class: StreamClass,
        reply: oneshot::Sender<Result<Stream>>,
    },
    Subscribe {
        topic: String,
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

#[derive(Clone)]
pub struct Handle {
    config: Arc<Validated>,
    commands: mpsc::Sender<Command>,
    priority: mpsc::Sender<Command>,
    status: watch::Receiver<Status>,
    events: broadcast::Sender<Event>,
    pools: Pools,
    cancelled: CancellationToken,
    failures: Arc<Counters>,
}

impl Handle {
    pub(crate) fn record_failure(&self, error: &Error) {
        self.failures.error(error);
    }

    pub(crate) fn configured_priority(&self) -> bool {
        self.config.config.has_priority()
    }

    pub(crate) fn class(&self, protocol: &str) -> StreamClass {
        self.config.config.class(protocol)
    }

    pub fn cancel(&self) {
        self.cancelled.cancel();
    }

    pub fn status(&self) -> Status {
        let mut status = self.status.borrow().clone();
        status.failures = self.failures.snapshot();
        status
    }

    pub fn active_streams(&self) -> usize {
        self.pools.active()
    }

    pub fn waiting_control_opens(&self) -> usize {
        self.pools.waiting()
    }

    pub fn events(&self) -> broadcast::Receiver<Event> {
        self.events.subscribe()
    }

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

        let class = self.config.config.class(protocol);
        let protocol = self
            .config
            .protocols
            .get(protocol)
            .ok_or(Error::Unauthorized)?
            .clone();
        let deadline = Instant::now() + self.config.config.deadline();
        let permit = match class {
            StreamClass::Priority => tokio::select! {
                () = self.cancelled.cancelled() => return Err(Error::Closed),
                result = self.pools.priority(deadline) => result?,
            },
            StreamClass::Application | StreamClass::Bulk => self.pools.try_acquire(class)?,
        };
        let (reply, response) = oneshot::channel();
        let command = Command::Open {
            peer,
            protocol,
            deadline,
            permit,
            class,
            reply,
        };
        match class {
            StreamClass::Application => queue(&self.commands, command)?,
            StreamClass::Bulk | StreamClass::Priority => queue(&self.priority, command)?,
        }
        time::timeout_at(deadline, response)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::Closed)?
    }

    pub async fn request(&self, peer: PeerId, protocol: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        if bytes.len() > self.config.config.limits.frame_bytes {
            self.failures.record(FailureKind::Protocol);
            return Err(Error::invalid("request exceeds frame limit"));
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

    pub async fn subscribe(&self, topic: &str) -> Result<()> {
        if !self.config.config.topics.contains(topic) {
            self.failures.record(FailureKind::Authorization);
            return Err(Error::Unauthorized);
        }

        let (reply, response) = oneshot::channel();
        queue(
            &self.commands,
            Command::Subscribe {
                topic: topic.into(),
                reply,
            },
        )?;
        response.await.map_err(|_| Error::Closed)?
    }

    pub async fn publish(&self, topic: &str, bytes: Vec<u8>) -> Result<()> {
        if !self.config.config.topics.contains(topic) {
            self.failures.record(FailureKind::Authorization);
            return Err(Error::Unauthorized);
        }

        if bytes.len() > self.config.config.limits.gossip_bytes {
            self.failures.record(FailureKind::Protocol);
            return Err(Error::invalid("gossip payload exceeds limit"));
        }

        let (reply, response) = oneshot::channel();
        queue(
            &self.commands,
            Command::Publish {
                topic: topic.into(),
                bytes,
                reply,
            },
        )?;
        response.await.map_err(|_| Error::Closed)?
    }

    pub async fn revoke(&self, peer: PeerId) -> Result<()> {
        let (reply, response) = oneshot::channel();
        queue(&self.priority, Command::Revoke { peer, reply })?;
        response.await.map_err(|_| Error::Closed)?
    }
}

fn queue(sender: &mpsc::Sender<Command>, command: Command) -> Result<()> {
    sender.try_send(command).map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => Error::Overloaded,
        mpsc::error::TrySendError::Closed(_) => Error::Closed,
    })
}

pub struct Runtime {
    handle: Handle,
    incoming: Option<mpsc::Receiver<Incoming>>,
    task: Option<JoinHandle<Result<()>>>,
}

impl Runtime {
    pub fn start(identity: Identity, config: Config, validator: Option<Validator>) -> Result<Self> {
        let validated = Arc::new(config.validated()?);
        let peer = identity.peer_id();
        if validated.peers.contains_key(&peer) {
            return Err(Error::invalid(
                "local identity cannot be a configured remote peer",
            ));
        }

        let cancelled = CancellationToken::new();
        let relay_budget = validated
            .config
            .relay_server
            .as_ref()
            .map(|limits| Arc::new(Budget::new(limits)));
        let mut swarm = behaviour::build(
            identity,
            &validated,
            cancelled.clone(),
            relay_budget.clone(),
        )?;
        for address in &validated.config.listen {
            swarm.listen_on(address.clone())?;
        }

        let limits = &validated.config.limits;
        let (command_tx, commands) = mpsc::channel(limits.commands);
        let (priority_tx, priority) = mpsc::channel(limits.management_streams);
        let (incoming_tx, incoming_rx) = mpsc::channel(limits.streams + limits.management_streams);
        let (events, _) = broadcast::channel(limits.events);
        let (status_tx, status) = watch::channel(Status::initial(peer, &validated));
        let pools = Pools::new(&validated);
        let failures = Arc::new(Counters::default());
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
        let task = tokio::spawn(
            Driver {
                traffic: Arc::new(Traffic::new(limits.bulk_bytes_per_second)),
                relay_listeners: relay_listeners(&validated.config),
                validated,
                swarm,
                commands,
                priority,
                incoming_tx,
                status: status_tx,
                events,
                pools,
                relay_budget,
                cancelled,
                failures,
                validator,
                opens: JoinSet::new(),
                validations: JoinSet::new(),
                connections: BTreeMap::new(),
                retries: BTreeMap::new(),
                pending_opens: VecDeque::new(),
                unverified_streams: VecDeque::new(),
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

    pub fn handle(&self) -> Handle {
        self.handle.clone()
    }

    pub fn take_incoming(&mut self) -> Result<mpsc::Receiver<Incoming>> {
        self.incoming
            .take()
            .ok_or_else(|| Error::conflict("incoming handler already taken"))
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.handle.cancelled.cancel();
        if let Some(task) = self.task.take() {
            task.await??;
        }
        Ok(())
    }
}

fn relay_listeners(config: &Config) -> BTreeMap<Multiaddr, RelayListener> {
    config
        .relays
        .iter()
        .map(|address| {
            let listener = RelayListener {
                id: None,
                retry: Retry::default(),
            };
            (address.clone(), listener)
        })
        .collect()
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
        if self.since.elapsed() >= RATE_WINDOW {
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
            delay: FIRST_RETRY,
        }
    }
}

impl Retry {
    fn failed(&mut self) {
        self.next = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(MAX_RETRY);
    }
}

struct RelayListener {
    id: Option<ListenerId>,
    retry: Retry,
}

struct Validation {
    message: GossipMessage,
    id: MessageId,
    via: PeerId,
    accepted: bool,
}

struct Driver {
    validated: Arc<Validated>,
    swarm: Swarm<Behaviour>,
    commands: mpsc::Receiver<Command>,
    priority: mpsc::Receiver<Command>,
    incoming_tx: mpsc::Sender<Incoming>,
    status: watch::Sender<Status>,
    events: broadcast::Sender<Event>,
    pools: Pools,
    traffic: Arc<Traffic>,
    relay_budget: Option<Arc<Budget>>,
    cancelled: CancellationToken,
    failures: Arc<Counters>,
    validator: Option<Validator>,
    opens: JoinSet<()>,
    validations: JoinSet<Validation>,
    connections: BTreeMap<ConnectionId, Connection>,
    retries: BTreeMap<PeerId, Retry>,
    relay_listeners: BTreeMap<Multiaddr, RelayListener>,
    pending_opens: VecDeque<PendingOpen>,
    unverified_streams: VecDeque<UnverifiedStream>,
    rates: BTreeMap<PeerId, Rate>,
    local_rate: Rate,
}

struct UnverifiedStream {
    incoming: behaviour::streams::Incoming,
    deadline: Instant,
}

struct PendingOpen {
    peer: PeerId,
    protocol: StreamProtocol,
    deadline: Instant,
    permit: Permits,
    class: StreamClass,
    reply: oneshot::Sender<Result<Stream>>,
}
