use std::{
    collections::BTreeMap,
    future, io,
    num::NonZeroU64,
    pin::Pin,
    result,
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use capsid_attachment::direct;
use capsid_client::Stream;
use capsid_cluster_protocol::{
    DATA_PROTOCOL, RelayConnectivity,
    relay::{MAX_RELAY_WORKERS, RelayAssignment, RelayPoll},
};
use capsid_core::{IgnoreNotFound, len_u64, sync};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, Acceptor, ErrorLog, SESSION_LIFETIME},
};
use capsid_identity::private_read;
use capsid_membership::{
    self as membership, MemberLink, Renewer,
    p2p::{self, Network, PeerTraffic},
};
use capsid_model::{AgentTag, NodeId, ProcessIdentity, cluster::Role, time::BootId, versions};
use capsid_p2p::Incoming;
use capsid_placement::node::{Ingress, NodeAddress};
use capsid_protocol::reason;
use capsid_worker_journal::WorkerJournal;
use rustls::server;
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::{JoinError, JoinSet},
    time::{self, MissedTickBehavior},
};
use tokio_util::io::{InspectReader, InspectWriter};

use crate::agent::{self, Agent};

const MAX_CONNECTIONS: usize = 64;

const MAX_HELLO_BYTES: usize = 64 * 1024;

const POLL_INTERVAL: Duration = Duration::from_millis(500);

const ROUTE_LEASE: Duration = Duration::from_secs(3);

const HELLO_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Serialize, Deserialize)]
pub struct RelayStatus {
    pub node: NodeId,

    pub agent: AgentTag,

    pub host_boot_id: BootId,

    pub process: ProcessIdentity,

    pub destination: NodeAddress,

    pub controller_epoch: u64,

    pub connected: bool,

    pub workers: usize,

    pub connections: usize,

    pub bytes_from_clients: u64,

    pub bytes_from_workers: u64,

    pub error: Option<String>,
}

pub fn status(root: &StateRoot) -> Result<RelayStatus> {
    let member = membership::load_membership(root, Role::Proxy)?;
    let mut value: RelayStatus = private_read(&root.relay_status())?;
    if value.node != member.certificate.member.node {
        return Err(Error::internal("relay status belongs to another node"));
    }

    if !agent::running(&value.host_boot_id, &value.process)? {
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
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        let result = Pin::new(&mut self.stream).poll_read(cx, buffer);
        if self.recording && matches!(result, Poll::Ready(Ok(()))) {
            let bytes = &buffer.filled()[before..];
            if self.bytes.len().saturating_add(bytes.len()) > MAX_HELLO_BYTES {
                return Poll::Ready(Err(Error::invalid(format!(
                    "relay TLS hello exceeds {} KiB",
                    MAX_HELLO_BYTES / 1024
                ))
                .into_io()));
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
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

// The workers a relay may reach, until the lease from its last poll expires.
type Routes = Arc<RwLock<Option<(Instant, BTreeMap<NodeId, Ingress>)>>>;

#[derive(Default)]
struct Traffic {
    from_clients: AtomicU64,

    from_workers: AtomicU64,
}

impl Traffic {
    // Counts what passes through a client's socket as it does, however the
    // session ends.
    fn count<T: Stream>(&self, client: T) -> impl AsyncRead + AsyncWrite + Unpin + Send {
        InspectWriter::new(
            InspectReader::new(client, move |bytes: &[u8]| add(&self.from_clients, bytes)),
            move |bytes: &[u8]| add(&self.from_workers, bytes),
        )
    }
}

fn add(total: &AtomicU64, bytes: &[u8]) {
    total.fetch_add(len_u64(bytes.len()), Ordering::Relaxed);
}

#[derive(Clone)]
struct RelayContext {
    root: StateRoot,

    routes: Routes,

    traffic: Arc<Traffic>,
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
    let hello = capsid_host::with_deadline(
        HELLO_TIMEOUT,
        "relay TLS hello",
        tokio_rustls::LazyConfigAcceptor::new(
            server::Acceptor::default(),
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
        let protocols = client.alpn().map_or_default(Iterator::collect::<Vec<_>>);
        if !matches!(protocols.as_slice(), [only] if direct::WORKER_PROTOCOLS.contains(only)) {
            return Err(Error::denied(
                "relay requires an authorized worker protocol",
            ));
        }
    }

    let path = {
        let client = hello.client_hello();
        let name = client
            .server_name()
            .ok_or_else(|| Error::denied("relay requires worker SNI"))?;
        let routes = sync::read(&context.routes);
        let (deadline, routes) = routes
            .as_ref()
            .ok_or_else(|| Error::busy("relay has no controller authorization yet"))?;
        if Instant::now() >= *deadline {
            return Err(Error::busy("relay control lease expired"));
        }
        routes
            .iter()
            .find_map(|(node, path)| (name == capsid_identity::worker_name(*node)).then_some(*path))
            .ok_or_else(|| Error::denied("SNI does not identify an authorized worker"))?
    };
    let mut upstream = p2p::connect_data(&context.root, path).await?;
    upstream.write_all(&hello.io.bytes).await?;
    // The private peer tunnel buffers frames; the worker needs this hello
    // before the client's next read can make progress.
    upstream.flush().await?;
    add(&context.traffic.from_clients, &hello.io.bytes);
    let mut socket = context.traffic.count(hello.io.stream);
    capsid_host::with_deadline(
        SESSION_LIFETIME,
        "relay session",
        net::copy(&mut socket, &mut upstream),
    )
    .await??;
    Ok(())
}

pub async fn serve(root: &StateRoot, connectivity: RelayConnectivity) -> Result<()> {
    if let RelayConnectivity::Tcp { listen, advertise } = connectivity {
        if listen.port() == 0 {
            return Err(Error::invalid("relay requires a nonzero listener"));
        }

        NodeAddress::Tcp {
            endpoint: advertise,
        }
        .validate()?;
    }

    let _lock = membership::lock_node(root)?;
    claim_definition(root, connectivity)?;
    let mut endpoint = Endpoint::open(root, connectivity).await?;
    let mut relay = Relay::start(root, endpoint.destination)?;
    let mut connections = RelayConnections {
        set: JoinSet::new(),
        permits: Arc::new(Semaphore::new(MAX_CONNECTIONS)),
        context: RelayContext {
            root: root.to_owned(),
            routes: Arc::clone(&relay.routes),
            traffic: Arc::clone(&relay.traffic),
        },
        active: Arc::clone(&relay.active),
        data_limit: endpoint.data_limit,
    };
    let mut shutdown = capsid_host::Shutdown::listen()?;
    let mut tick = time::interval(POLL_INTERVAL);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let serving = async {
        loop {
            tokio::select! {
                Some(result) = connections.set.join_next(), if !connections.set.is_empty() => {
                    report_connection(result);
                }
                socket = accept(endpoint.listener.as_mut()) => connections.serve_tcp(socket),
                incoming = p2p::incoming(&mut endpoint.network) => {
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
        () = shutdown.requested() => Ok(()),
        result = serving => result,
    };
    connections.set.shutdown().await;
    relay.stop(&result)?;
    Network::finish(endpoint.network, result).await
}

// A relay identity keeps the bindings it first served with.
fn claim_definition(root: &StateRoot, connectivity: RelayConnectivity) -> Result<()> {
    if root.proxy_definition().try_exists()? {
        return Err(Error::conflict(
            "use a separate identity from service proxy state",
        ));
    }

    let definition = root.relay_definition();
    match private_read::<RelayConnectivity>(&definition).ignore_not_found()? {
        Some(old) if old != connectivity => Err(Error::conflict(
            "relay bindings are immutable; enroll another identity",
        )),
        Some(_) => Ok(()),
        None => Ok(capsid_host::atomic_json(&definition, &connectivity)?),
    }
}

// Where the relay accepts client connections and how workers reach it.
struct Endpoint {
    network: Option<Network>,
    listener: Option<Acceptor<TcpListener>>,
    destination: NodeAddress,
    data_limit: usize,
}

impl Endpoint {
    async fn open(root: &StateRoot, connectivity: RelayConnectivity) -> Result<Self> {
        match connectivity {
            RelayConnectivity::Tcp { listen, advertise } => {
                let network =
                    membership::start_peer(root, Role::Proxy, PeerTraffic::Control).await?;
                let listener = match TcpListener::bind(listen).await {
                    Ok(listener) => listener,
                    Err(error) => return Network::finish(network, Err(error.into())).await,
                };
                Ok(Self {
                    network,
                    listener: Some(Acceptor::new(listener, "relay listener")),
                    destination: NodeAddress::Tcp {
                        endpoint: advertise,
                    },
                    data_limit: 0,
                })
            }
            RelayConnectivity::Libp2p => {
                let network = membership::start_peer(root, Role::Proxy, PeerTraffic::Data).await?;
                let peer = network
                    .as_ref()
                    .ok_or_else(|| Error::invalid("peer proxy requires its enrolled runtime"))
                    .and_then(|network| Ok((network.require_data()?, network.peer_id()?)));
                let (data_limit, peer) = match peer {
                    Ok(peer) => peer,
                    Err(error) => return Network::finish(network, Err(error)).await,
                };
                Ok(Self {
                    network,
                    listener: None,
                    destination: NodeAddress::Libp2p { peer },
                    data_limit,
                })
            }
        }
    }
}

struct Relay<'a> {
    root: &'a StateRoot,
    link: MemberLink,
    renewer: Renewer,
    journal: WorkerJournal,
    agent: AgentTag,
    epoch: u64,
    sequence: NonZeroU64,
    pending: Option<RelayPoll>,
    acknowledged: BTreeMap<NodeId, Ingress>,
    status: RelayStatus,
    routes: Routes,
    active: Arc<AtomicUsize>,
    traffic: Arc<Traffic>,
}

impl<'a> Relay<'a> {
    fn start(root: &'a StateRoot, destination: NodeAddress) -> Result<Self> {
        let Agent {
            renewer,
            journal,
            tag,
            controller_epoch,
            host_boot_id,
            process,
        } = Agent::begin(root)?;
        let status = RelayStatus {
            node: renewer.membership().certificate.member.node,
            agent: tag,
            host_boot_id,
            process,
            destination,
            controller_epoch,
            connected: false,
            workers: 0,
            connections: 0,
            bytes_from_clients: 0,
            bytes_from_workers: 0,
            error: None,
        };
        let relay = Self {
            root,
            link: MemberLink::new(root.to_owned(), Role::Proxy),
            renewer,
            journal,
            agent: tag,
            epoch: controller_epoch,
            sequence: NonZeroU64::MIN,
            pending: None,
            acknowledged: BTreeMap::new(),
            status,
            routes: Arc::new(RwLock::new(None)),
            active: Arc::new(AtomicUsize::new(0)),
            traffic: Arc::default(),
        };
        relay.save()?;
        Ok(relay)
    }

    async fn tick(&mut self) -> Result<()> {
        let member = self.renewer.renew().await?;
        let request = self.pending.get_or_insert_with(|| RelayPoll {
            version: versions::CLUSTER_PROTOCOL,
            agent: self.agent,
            sequence: self.sequence,
            last_controller_epoch: self.epoch,
            destination: self.status.destination,
            workers: self.acknowledged.clone(),
        });
        let response = self.link.call_as(member, request).await;
        match response {
            Ok(snapshot) => self.apply(snapshot)?,
            Err(error) if agent::fatal(&error) => return Err(error),
            Err(error) => {
                self.status.connected = false;
                self.status.error = Some(reason::of(&error));
            }
        }

        if let Some(error) = self.renewer.error() {
            self.status.error = Some(error.to_owned());
        }
        self.save()
    }

    fn apply(&mut self, snapshot: RelayAssignment) -> Result<()> {
        if snapshot.version != versions::CLUSTER_PROTOCOL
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

        if snapshot.workers.len() > MAX_RELAY_WORKERS {
            return Err(Error::internal("attachment worker map exceeds capacity"));
        }

        self.journal.accept_controller_epoch(snapshot.epoch)?;
        self.renewer.save_controllers(&snapshot.controllers)?;
        self.epoch = snapshot.epoch.get();
        self.status.controller_epoch = self.epoch;
        self.acknowledged.clone_from(&snapshot.workers);
        self.status.workers = snapshot.workers.len();
        self.status.connected = true;
        self.status.error = None;
        *sync::write(&self.routes) = Some((Instant::now() + ROUTE_LEASE, snapshot.workers));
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
        status.bytes_from_clients = self.traffic.from_clients.load(Ordering::Relaxed);
        status.bytes_from_workers = self.traffic.from_workers.load(Ordering::Relaxed);
        Ok(capsid_host::atomic_json(
            &self.root.relay_status(),
            &status,
        )?)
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

struct RelayConnections {
    set: JoinSet<Result<()>>,
    permits: Arc<Semaphore>,
    context: RelayContext,
    active: Arc<AtomicUsize>,
    data_limit: usize,
}

impl RelayConnections {
    fn collect(&mut self) {
        while let Some(result) = self.set.try_join_next() {
            report_connection(result);
        }
    }

    fn serve_tcp(&mut self, socket: TcpStream) {
        self.collect();
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            return;
        };
        let (context, count) = (self.context.clone(), Count::start(&self.active));
        self.set.spawn(async move {
            let _held = (permit, count);
            net::configure_socket(&socket)?;
            forward(socket, context).await
        });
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

fn report_connection(result: result::Result<Result<()>, JoinError>) {
    if let Err(error) = result.map_err(Error::from).flatten() {
        CONNECTION_ERRORS.report(&error);
    }
}

async fn accept(listener: Option<&mut Acceptor<TcpListener>>) -> TcpStream {
    match listener {
        Some(listener) => listener.next().await,
        None => future::pending().await,
    }
}
