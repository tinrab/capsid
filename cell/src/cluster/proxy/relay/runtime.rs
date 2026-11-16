use std::{
    collections::BTreeMap,
    future, io,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll as TaskPoll},
    time::{Duration, Instant},
};

use cell_p2p::Incoming;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    signal::unix::{SignalKind, signal},
    sync::Semaphore,
    task::{JoinError, JoinSet},
    time::MissedTickBehavior,
};

use super::{Poll, Snapshot};
use crate::{
    client::Stream,
    cluster::{
        self, Role, attachments, connectivity, ingress,
        membership::{self, Membership},
        now,
        p2p::{self, Network},
        peers::{self, DATA_PROTOCOL},
        pki, private_read, private_services,
        transport::{self, Route},
    },
    domain::{AgentTag, NodeId, ProcessIdentity},
    error::{Category, Error, Result},
    host::{self, StateLayout},
    net::{ErrorLog, SESSION_LIFETIME},
    node::{Destination, Ingress},
    reason,
    store::WorkerJournal,
    versions,
};

const STATUS: &str = "relay-status.json";

const MAX_CONNECTIONS: usize = 64;

const MAX_WORKERS: usize = 1024;

const MAX_HELLO_BYTES: usize = 64 * 1024;

const RELAY_BUFFER_BYTES: usize = 8192;

const RENEW_BEFORE: i64 = 3600;

const POLL_INTERVAL: Duration = Duration::from_millis(500);

const ROUTE_LEASE: Duration = Duration::from_secs(3);

const HELLO_TIMEOUT: Duration = Duration::from_secs(5);

const WORKER_PROTOCOLS: [&[u8]; 3] = [
    attachments::direct::ALPN,
    private_services::ALPN,
    ingress::ALPN,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Connectivity {
    Tcp {
        listen: SocketAddr,

        advertise: SocketAddr,
    },

    Libp2p,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Status {
    pub node: NodeId,

    pub agent: AgentTag,

    pub host_boot_id: String,

    pub process: ProcessIdentity,

    pub destination: Destination,

    pub controller_epoch: u64,

    pub connected: bool,

    pub workers: usize,

    pub connections: usize,

    pub bytes_from_clients: u64,

    pub bytes_from_workers: u64,

    pub error: Option<String>,
}

pub fn status(root: &Path) -> Result<Status> {
    let member = membership::load_membership_as(root, Role::Proxy)?;
    let mut value: Status = private_read(&root.join(STATUS))?;
    if value.node != member.certificate.member.node {
        return Err(Error::internal("relay status belongs to another node"));
    }

    if value.host_boot_id != host::boot_id()? || !host::process_is_live(&value.process)? {
        value.connected = false;
        value.connections = 0;
        value.error = Some("relay process is not running".into());
    }
    Ok(value)
}

struct Recording<T> {
    stream: T,
    bytes: Vec<u8>,
    recording: bool,
}

impl<T: AsyncRead + Unpin> AsyncRead for Recording<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> TaskPoll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buffer);
        if self.recording && matches!(result, TaskPoll::Ready(Ok(()))) {
            let bytes = &buffer.filled()[before..];
            if self.bytes.len().saturating_add(bytes.len()) > MAX_HELLO_BYTES {
                return TaskPoll::Ready(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "relay TLS hello exceeds 64 KiB",
                )));
            }

            self.bytes.extend_from_slice(bytes);
        }
        result
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for Recording<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> TaskPoll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> TaskPoll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> TaskPoll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

type Routes = Arc<RwLock<Option<(Instant, BTreeMap<NodeId, Ingress>)>>>;

#[derive(Clone)]
struct RelayContext {
    root: PathBuf,
    routes: Routes,
    traffic: Arc<(AtomicU64, AtomicU64)>,
}

struct Count(Arc<AtomicUsize>);

impl Count {
    fn start(active: &Arc<AtomicUsize>) -> Self {
        active.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(active))
    }
}

impl Drop for Count {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

async fn forward<T: Stream + 'static>(socket: T, context: RelayContext) -> Result<()> {
    let hello = host::with_deadline(
        HELLO_TIMEOUT,
        "relay TLS hello",
        tokio_rustls::LazyConfigAcceptor::new(
            rustls::server::Acceptor::default(),
            Recording {
                stream: socket,
                bytes: Vec::new(),
                recording: true,
            },
        ),
    )
    .await??;
    {
        let client = hello.client_hello();
        let protocols = client
            .alpn()
            .map(|protocols| protocols.collect::<Vec<_>>())
            .unwrap_or_default();
        if !matches!(protocols.as_slice(), [only] if WORKER_PROTOCOLS.contains(only)) {
            return Err(Error::denied(
                "relay requires an authorized worker protocol",
            ));
        }
    }

    let path = {
        let client = hello.client_hello();
        let name = client
            .server_name()
            .ok_or_else(|| Error::internal("relay requires worker SNI"))?;
        let routes = context
            .routes
            .read()
            .map_err(|_| Error::internal("relay routes unavailable"))?;
        let (deadline, routes) = routes
            .as_ref()
            .ok_or_else(|| Error::internal("relay is not authorized"))?;
        if Instant::now() >= *deadline {
            return Err(Error::internal("relay control lease expired"));
        }
        routes
            .iter()
            .find_map(|(node, path)| (name == pki::worker_name(*node)).then_some(*path))
            .ok_or_else(|| Error::denied("SNI does not identify an authorized worker"))?
    };
    let mut upstream = p2p::connect_data(&context.root, path).await?;
    upstream.write_all(&hello.io.bytes).await?;
    // The private peer tunnel buffers frames; the worker needs this hello
    // before the client's next read can make progress.
    upstream.flush().await?;
    let prefix = hello.io.bytes.len() as u64;
    let mut socket = hello.io.stream;
    let (sent, received) = host::with_deadline(
        SESSION_LIFETIME,
        "relay session",
        tokio::io::copy_bidirectional_with_sizes(
            &mut socket,
            &mut upstream,
            RELAY_BUFFER_BYTES,
            RELAY_BUFFER_BYTES,
        ),
    )
    .await??;
    context
        .traffic
        .0
        .fetch_add(sent + prefix, Ordering::Relaxed);
    context.traffic.1.fetch_add(received, Ordering::Relaxed);
    Ok(())
}

pub async fn serve(root: &Path, connectivity: Connectivity) -> Result<()> {
    if let Connectivity::Tcp { listen, advertise } = connectivity {
        if listen.port() == 0 {
            return Err(Error::invalid("relay requires a nonzero listener"));
        }

        Destination::Tcp {
            endpoint: advertise,
        }
        .validate()?;
    }

    let _lock = membership::lock(root)?;
    if root.recovery_pending().try_exists()? || root.join("proxy-definition.json").try_exists()? {
        return Err(Error::conflict(
            "finish pending recovery and use a separate identity from service proxy state",
        ));
    }

    let definition = root.join("relay-definition.json");
    if definition.exists() {
        let old: Connectivity = private_read(&definition)?;
        if old != connectivity {
            return Err(Error::conflict(
                "relay bindings are immutable; enroll another identity",
            ));
        }
    } else {
        host::atomic_json(&definition, &connectivity)?;
    }

    let mut network = match connectivity {
        Connectivity::Libp2p => Network::start_data(root, &member_of(root)?.cluster)?,
        Connectivity::Tcp { .. } => Network::start(root, &member_of(root)?.cluster)?,
    };
    let data_limit = match connectivity {
        Connectivity::Libp2p => network
            .as_ref()
            .ok_or_else(|| Error::invalid("peer proxy requires its enrolled runtime"))?
            .require_data()?,
        Connectivity::Tcp { .. } => 0,
    };
    if cluster::present(&root.renewal_pending())? {
        membership::renew_as_locked(root, Role::Proxy).await?;
    }

    if network.is_some() {
        peers::bind_locked(root, Role::Proxy).await?;
    }

    let destination = match connectivity {
        Connectivity::Tcp { advertise, .. } => Destination::Tcp {
            endpoint: advertise,
        },
        Connectivity::Libp2p => Destination::Libp2p {
            peer: network
                .as_ref()
                .ok_or_else(|| Error::internal("missing proxy peer runtime"))?
                .peer_id()?,
        },
    };
    let listener = match connectivity {
        Connectivity::Tcp { listen, .. } => Some(TcpListener::bind(listen).await?),
        Connectivity::Libp2p => None,
    };
    let mut relay = Relay::start(root, destination)?;
    let mut connections = Connections {
        set: JoinSet::new(),
        permits: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        context: RelayContext {
            root: root.to_owned(),
            routes: Arc::clone(&relay.routes),
            traffic: Arc::clone(&relay.traffic),
        },
        active: Arc::clone(&relay.active),
        data_limit,
    };
    let mut term = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut tick = tokio::time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let serving = async {
        loop {
            tokio::select! {
                Some(result) = connections.set.join_next(), if !connections.set.is_empty() => {
                    report_connection(result);
                }
                accepted = accept(listener.as_ref()) => connections.serve_tcp(accepted?)?,
                incoming = p2p::incoming(&mut network) => {
                    let incoming =
                        incoming.ok_or_else(|| Error::internal("proxy peer runtime stopped"))?;
                    connections.serve_peer(incoming);
                }
                _ = tick.tick() => relay.tick().await?,
            }
        }
    };
    // Signals must cancel an in-flight poll or renewal, including while the
    // relay path is unavailable. Retained request state owns any uncertain reply.
    let result = tokio::select! {
        _ = term.recv() => Ok(()),
        _ = interrupt.recv() => Ok(()),
        result = serving => result,
    };
    connections.set.shutdown().await;
    relay.stop(&result)?;
    Network::finish(network, result).await
}

fn member_of(root: &Path) -> Result<Membership> {
    membership::load_membership_as(root, Role::Proxy)
}

struct Relay<'a> {
    root: &'a Path,
    member: Membership,
    journal: WorkerJournal,
    agent: AgentTag,
    epoch: u64,
    sequence: NonZeroU64,
    pending: Option<Poll>,
    acknowledged: BTreeMap<NodeId, Ingress>,
    status: Status,
    routes: Routes,
    active: Arc<AtomicUsize>,
    traffic: Arc<(AtomicU64, AtomicU64)>,
}

impl<'a> Relay<'a> {
    fn start(root: &'a Path, destination: Destination) -> Result<Self> {
        let member = member_of(root)?;
        let mut journal = WorkerJournal::open(&root.worker_db())?;
        let started = journal.begin_proxy()?;
        let status = Status {
            node: member.certificate.member.node,
            agent: started.tag,
            host_boot_id: host::boot_id()?,
            process: host::process_identity(std::process::id())?,
            destination,
            controller_epoch: started.controller_epoch,
            connected: false,
            workers: 0,
            connections: 0,
            bytes_from_clients: 0,
            bytes_from_workers: 0,
            error: None,
        };
        let relay = Self {
            root,
            member,
            journal,
            agent: started.tag,
            epoch: started.controller_epoch,
            sequence: NonZeroU64::MIN,
            pending: None,
            acknowledged: BTreeMap::new(),
            status,
            routes: Arc::new(RwLock::new(None)),
            active: Arc::new(AtomicUsize::new(0)),
            traffic: Arc::new((AtomicU64::new(0), AtomicU64::new(0))),
        };
        relay.save()?;
        Ok(relay)
    }

    async fn tick(&mut self) -> Result<()> {
        if self.member.certificate.member.expires_at <= now()? + RENEW_BEFORE {
            membership::renew_as_locked(self.root, Role::Proxy).await?;
            self.member = member_of(self.root)?;
        }

        let request = self.pending.get_or_insert_with(|| Poll {
            version: versions::CLUSTER,
            agent: self.agent,
            sequence: self.sequence,
            last_controller_epoch: self.epoch,
            destination: self.status.destination,
            workers: self.acknowledged.clone(),
        });
        let response = transport::request::<Snapshot>(
            &self.member.cluster,
            Some(self.member.credentials()),
            Route::ProxyRelay,
            request,
        )
        .await;
        match response {
            Ok(snapshot) => self.apply(snapshot)?,
            Err(error)
                if matches!(
                    error.category(),
                    Category::PermissionDenied | Category::InvalidInput | Category::Conflict
                ) =>
            {
                return Err(error);
            }
            Err(error) => {
                self.status.connected = false;
                self.status.error = Some(reason::of(&error));
            }
        }
        self.save()
    }

    fn apply(&mut self, snapshot: Snapshot) -> Result<()> {
        if snapshot.version != versions::CLUSTER
            || snapshot.node != self.status.node
            || snapshot.epoch.get() < self.epoch
        {
            return Err(Error::internal(
                "relay response changed identity or moved backwards",
            ));
        }

        for ingress in snapshot.workers.values() {
            ingress.validate()?;
        }

        if snapshot.workers.len() > MAX_WORKERS {
            return Err(Error::internal("attachment worker map exceeds capacity"));
        }

        self.journal.accept_controller_epoch(snapshot.epoch)?;
        self.epoch = snapshot.epoch.get();
        self.status.controller_epoch = self.epoch;
        self.acknowledged.clone_from(&snapshot.workers);
        self.status.workers = snapshot.workers.len();
        self.status.connected = true;
        self.status.error = None;
        *self
            .routes
            .write()
            .map_err(|_| Error::internal("relay routes unavailable"))? =
            Some((Instant::now() + ROUTE_LEASE, snapshot.workers));
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| Error::internal("relay sequence exhausted"))?;
        self.pending = None;
        Ok(())
    }

    fn save(&self) -> Result<()> {
        let mut status = self.status.clone();
        status.connections = self.active.load(Ordering::Relaxed);
        status.bytes_from_clients = self.traffic.0.load(Ordering::Relaxed);
        status.bytes_from_workers = self.traffic.1.load(Ordering::Relaxed);
        Ok(host::atomic_json(&self.root.join(STATUS), &status)?)
    }

    fn stop(&mut self, result: &Result<()>) -> Result<()> {
        self.status.connected = false;
        if let Err(error) = result {
            self.status.error = Some(reason::of(error));
        }

        self.active.store(0, Ordering::Relaxed);
        self.save()
    }
}

struct Connections {
    set: JoinSet<Result<()>>,
    permits: Arc<Semaphore>,
    context: RelayContext,
    active: Arc<AtomicUsize>,
    data_limit: usize,
}

impl Connections {
    fn collect(&mut self) {
        while let Some(result) = self.set.try_join_next() {
            report_connection(result);
        }
    }

    fn serve_tcp(&mut self, socket: TcpStream) -> Result<()> {
        self.collect();
        connectivity::configure_socket(&socket)?;
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return Ok(());
        };
        let (context, count) = (self.context.clone(), Count::start(&self.active));
        self.set.spawn(async move {
            let _held = (permit, count);
            forward(socket, context).await
        });
        Ok(())
    }

    fn serve_peer(&mut self, incoming: Incoming) {
        self.collect();
        if !incoming.management
            || incoming.protocol != DATA_PROTOCOL
            || self.data_limit == 0
            || self.set.len() >= self.data_limit
        {
            return;
        }

        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return;
        };
        let (context, count) = (self.context.clone(), Count::start(&self.active));
        self.set.spawn(async move {
            let _held = (permit, count);
            let root = context.root.clone();
            p2p::with_authority(&root, Role::Proxy, incoming.peer, |origin| async move {
                origin.controller()?;
                forward(incoming.stream, context).await
            })
            .await
        });
    }
}

static CONNECTION_ERRORS: ErrorLog = ErrorLog::new("relay connection");

fn report_connection(result: std::result::Result<Result<()>, JoinError>) {
    if let Err(error) = result.map_err(Error::from).flatten() {
        CONNECTION_ERRORS.report(&error);
    }
}

async fn accept(listener: Option<&TcpListener>) -> io::Result<TcpStream> {
    match listener {
        Some(listener) => listener.accept().await.map(|(socket, _)| socket),
        None => future::pending().await,
    }
}
