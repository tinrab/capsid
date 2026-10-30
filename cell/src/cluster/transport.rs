//! A bounded TLS listener exposes enrollment and worker identity operations only.

use axum::{
    body::Bytes,
    http::{Method, Request, Response, StatusCode},
};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use serde::{Serialize, de::DeserializeOwned};
use std::{
    convert::Infallible,
    io,
    net::SocketAddr,
    num::NonZeroU64,
    path::{Path, PathBuf},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::controllers::{self, artifacts};
use super::{
    BODY_LIMIT, Endpoint, Enrollment, Grant, Identity, Info, Renewal, Role, digest, initialize,
    now, pki, present, private_read,
    registry::Registry,
    sessions::{Connect, Disconnect, Heartbeat},
};
use crate::{domain::NodeId, store::Replicated};

mod client;
mod control;
mod routes;
pub(super) use client::{attachment_connect, request, request_bytes};
use routes::handle;

pub(super) const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a reused controller connection may wait for its next request.
const CONTROLLER_IDLE: Duration = Duration::from_secs(30);

/// Reach controller `target` over exactly the control transport captured in
/// the enrollment trust record.
pub(super) async fn connect(
    info: &Info,
    target: Endpoint,
) -> io::Result<crate::client::Attachment> {
    connect_protocol(info, target, super::peers::CONTROL_PROTOCOL).await
}

pub(super) async fn connect_bulk(
    info: &Info,
    target: Endpoint,
) -> io::Result<crate::client::Attachment> {
    connect_protocol(info, target, super::peers::BULK_PROTOCOL).await
}

// Guest-driven authority work shares the bounded bulk pool so it cannot consume
// the peer runtime's reserved heartbeat and lifecycle-control stream capacity.
fn bulk_path(path: &str) -> bool {
    matches!(
        path,
        "/worker/v1/artifact" | "/worker/v1/attachment" | "/worker/v1/workspace-data"
    ) || path == super::egress::PATH
        || path == super::egress::CREDENTIAL_PATH
        || path == super::ledgers::PATH
        || path == artifacts::PATH
}

async fn connect_protocol(
    info: &Info,
    target: Endpoint,
    protocol: &str,
) -> io::Result<crate::client::Attachment> {
    super::p2p::connect_destination(
        info.peer_directory.as_deref(),
        info.control_destination(target)?,
        protocol,
    )
    .await
}

struct Task(JoinHandle<()>);
impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Listener {
    // Keeps the controller group running for as long as the cluster listens,
    // so per-request registry handles join it instead of starting their own.
    _registry: Replicated,
    /// Copies referenced images from peer controllers.
    _artifacts: Task,
    stop: Option<oneshot::Sender<()>>,
    task: Task,
}
impl Drop for Listener {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// Owns this daemon's optional private cluster listener.
pub struct Service {
    pub(crate) attachments: Arc<super::attachments::Broker>,
    listener: Mutex<Option<Listener>>,
    operations: Operations,
    execution: Arc<OnceLock<crate::api::ExecutionHandle>>,
    peer_streams: Mutex<JoinSet<io::Result<()>>>,
    peer_stop: tokio_util::sync::CancellationToken,
}

#[derive(Clone)]
struct Operations {
    general: Arc<Semaphore>,
    egress: Arc<Semaphore>,
}

impl Default for Operations {
    fn default() -> Self {
        Self {
            general: Arc::new(Semaphore::new(32)),
            egress: Arc::new(Semaphore::new(8)),
        }
    }
}

impl Default for Service {
    fn default() -> Self {
        Self {
            attachments: Arc::default(),
            listener: Mutex::new(None),
            operations: Operations::default(),
            execution: Arc::new(OnceLock::new()),
            peer_streams: Mutex::new(JoinSet::new()),
            peer_stop: tokio_util::sync::CancellationToken::new(),
        }
    }
}

impl Operations {
    async fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce() -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let permit = Arc::clone(&self.general).try_acquire_owned().map_err(|_| {
            io::Error::new(
                io::ErrorKind::WouldBlock,
                "cluster control operations are at capacity",
            )
        })?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            operation()
        })
        .await
        .map_err(io::Error::other)?
    }
    async fn drain(&self) {
        let _guard = Arc::clone(&self.general).acquire_many_owned(32).await;
    }
}

impl Service {
    pub(crate) async fn peer_data(
        &self,
        root: PathBuf,
        proxy: NodeId,
        peer: cell_p2p::PeerId,
        upgrade: hyper::upgrade::OnUpgrade,
        permit: tokio::sync::OwnedSemaphorePermit,
    ) -> io::Result<()> {
        let lookup = move |root: PathBuf| {
            move || {
                let identity = identity(&root)?;
                let registry = Registry::open(&root.join("cluster"), &identity)?;
                let binding = registry.binding_for_peer(peer, now()?)?;
                if binding.role != Role::Proxy || binding.node != proxy {
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        "peer attachment destination is not an enrolled proxy",
                    ));
                }
                let actor = super::proxy::relay::peer_actor(&registry.connection, proxy, peer)?;
                Ok((binding, actor))
            }
        };
        let binding = self.operations.run(lookup(root.clone())).await?;
        let mut remote = super::p2p::connect_destination(
            Some(&super::p2p::local_directory(&root)),
            crate::node::Destination::Libp2p { peer },
            super::peers::DATA_PROTOCOL,
        )
        .await?;
        let mut tasks = self.peer_streams.lock().await;
        while let Some(result) = tasks.try_join_next() {
            if let Err(error) = result.map_err(io::Error::other).and_then(|value| value) {
                eprintln!(
                    "peer attachment: {}",
                    error.to_string().chars().take(512).collect::<String>()
                );
            }
        }
        if self.peer_stop.is_cancelled() || tasks.len() >= 32 {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "peer attachment bridge unavailable",
            ));
        }
        let stop = self.peer_stop.clone();
        let operations = self.operations.clone();
        tasks.spawn(async move {
            let _permit=permit;
            let transfer=async {
                let upgraded=tokio::time::timeout(Duration::from_secs(5),upgrade).await.map_err(io::Error::other)?.map_err(io::Error::other)?;
                let mut local=TokioIo::new(upgraded);
                tokio::io::copy_bidirectional(&mut local,&mut remote).await.map(|_|())
            };
            let checking=async {
                loop {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let current=operations.run(lookup(root.clone())).await?;
                    if current.0.generation!=binding.0.generation || current.1!=binding.1 {return Err(io::Error::new(io::ErrorKind::PermissionDenied,"proxy peer binding or process changed"));}
                }
            };
            tokio::select! {_=stop.cancelled()=>Ok(()),result=transfer=>result,result=checking=>result}
        });
        Ok(())
    }

    /// Explicitly initialize an optional persistent peer profile before cluster bootstrap.
    pub async fn configure_peer(&self, root: PathBuf, config: cell_p2p::Config) -> io::Result<()> {
        let owner = self.execution.get().cloned();
        self.operations
            .run(move || match owner {
                Some(owner) => owner.configure_peer(config),
                None => super::p2p::configure(&root, &config),
            })
            .await
    }
    /// Inspect enrolled peer bindings through the protected local administrator API.
    pub async fn peer_bindings(&self, root: PathBuf) -> io::Result<Vec<super::peers::Binding>> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?.peer_bindings()
            })
            .await
    }

    /// Explicitly replace a retained peer identity after administrator review of its new proof.
    pub async fn replace_peer(
        &self,
        root: PathBuf,
        expected: cell_p2p::PeerId,
        request: super::peers::BindRequest,
    ) -> io::Result<super::peers::Binding> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?.replace_peer(
                    expected,
                    &request,
                    now()?,
                )
            })
            .await
    }

    /// Issue replacement credentials for an existing worker through administrator access.
    pub async fn recover_credentials(
        &self,
        root: PathBuf,
        request: super::RecoveryRequest,
    ) -> io::Result<super::RecoveryCertificate> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?
                    .recover_credentials(&request, now()?)
            })
            .await
    }
    pub(crate) fn attach_execution(&self, owner: crate::api::ExecutionHandle) {
        self.execution.get_or_init(|| owner);
    }
    /// Stop the listener and its bounded connection tasks before daemon exit.
    pub async fn shutdown(&self) {
        self.peer_stop.cancel();
        self.peer_streams.lock().await.shutdown().await;
        if let Some(mut listener) = self.listener.lock().await.take() {
            if let Some(stop) = listener.stop.take() {
                let _ = stop.send(());
            }
            if let Err(error) = (&mut listener.task.0).await {
                eprintln!(
                    "cluster listener shutdown: {}",
                    error.to_string().chars().take(512).collect::<String>()
                );
            }
        }
        self.attachments.shutdown().await;
        self.operations.drain().await;
    }
    /// Promote this standalone node without replacing its controller or workload state.
    pub async fn initialize(
        &self,
        root: &Path,
        node: NodeId,
        endpoint: Endpoint,
        control_transport: super::ControlTransport,
    ) -> io::Result<Info> {
        let mut guard = self.listener.lock().await;
        let directory = root.to_owned();
        let identity = self
            .operations
            .run(move || initialize(&directory, node, endpoint, control_transport))
            .await?;
        let info = identity.info.clone();
        if guard.is_none() {
            *guard = Some(
                start(
                    root.to_owned(),
                    identity,
                    self.operations.clone(),
                    Arc::clone(&self.execution),
                    Arc::clone(&self.attachments),
                )
                .await?,
            );
        }
        Ok(info)
    }

    /// Resume a committed or interrupted cluster bootstrap before accepting local API calls.
    pub async fn resume(&self, root: &Path, node: NodeId) -> io::Result<()> {
        let directory = root.join("cluster");
        for name in ["identity.json", "bootstrap.json"] {
            if present(&directory.join(name))? {
                let identity: Identity = private_read(&directory.join(name))?;
                self.initialize(
                    root,
                    node,
                    identity.endpoint,
                    identity.info.control_transport,
                )
                .await?;
                return Ok(());
            }
        }
        if Registry::initialized(&directory)? {
            return Err(io::Error::other(
                "cluster signing identity is missing; restore it before restarting this controller",
            ));
        }
        Ok(())
    }
}

/// Publish this controller's address and start a new controller incarnation,
/// so sessions accepted by a previous leader are fenced.
fn take_leadership(root: &Path, identity: &Identity) -> io::Result<NonZeroU64> {
    let mut registry = Registry::open(&root.join("cluster"), identity)?;
    registry
        .connection
        .set_address(&SocketAddr::from(identity.endpoint).to_string())
        .map_err(io::Error::other)?;
    registry.next_controller_epoch()
}

pub(super) fn identity(root: &Path) -> io::Result<Identity> {
    let value: Identity = private_read(&root.join("cluster/identity.json"))?;
    value.info.validate()?;
    Registry::open(&root.join("cluster"), &value)?;
    Ok(value)
}

impl Service {
    /// Inspect public cluster identity without exposing signing keys.
    pub async fn info(&self, root: PathBuf) -> io::Result<Info> {
        self.operations
            .run(move || identity(&root).map(|v| v.info))
            .await
    }
    /// Issue a short-lived role-scoped enrollment file through local administrator access.
    pub async fn token(&self, root: PathBuf, role: Role, ttl: u32) -> io::Result<Grant> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?.token(role, ttl, now()?)
            })
            .await
    }
    /// Revoke this node's certificates and deny its enrollment receipt on retry.
    pub async fn revoke(&self, root: PathBuf, node: NodeId) -> io::Result<()> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?.revoke(node)
            })
            .await
    }

    pub(crate) async fn attachment_plan(
        &self,
        root: PathBuf,
        worker: NodeId,
    ) -> io::Result<Option<super::proxy::relay::Plan>> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                let registry = Registry::open(&root.join("cluster"), &identity)?;
                super::proxy::relay::select(&registry, worker)
            })
            .await
    }

    pub(crate) async fn delegate_attachment(
        &self,
        root: PathBuf,
        plan: super::proxy::relay::Plan,
        target: super::attachments::Target,
        operation: super::attachments::Operation,
        scope: Box<dyn Send>,
    ) -> io::Result<super::attachments::direct::Delegation> {
        let broker = Arc::clone(&self.attachments);
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                broker.delegate(&identity, plan, target, operation, scope)
            })
            .await
    }

    /// Inspect registered attachment relays through administrator access.
    pub async fn relays(&self, root: PathBuf) -> io::Result<Vec<super::proxy::relay::Inspection>> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                let registry = Registry::open(&root.join("cluster"), &identity)?;
                super::proxy::relay::inspect(&registry)
            })
            .await
    }

    /// Inspect retained proxy listener ownership through administrator access.
    pub async fn proxy_ownership(
        &self,
        root: PathBuf,
        node: NodeId,
    ) -> io::Result<super::proxy::Ownership> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                let mut registry = Registry::open(&root.join("cluster"), &identity)?;
                super::proxy::routes::fencing::inspect(&mut registry, node)
            })
            .await
    }

    /// Record an external fence and atomically revoke and release this proxy.
    pub async fn fence_proxy(
        &self,
        root: PathBuf,
        node: NodeId,
        request: super::proxy::FenceRequest,
    ) -> io::Result<super::proxy::FenceReceipt> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                let mut registry = Registry::open(&root.join("cluster"), &identity)?;
                super::proxy::routes::fencing::fence(&mut registry, node, request)
            })
            .await
    }

    /// List enrolled nodes and freshness of their current worker observations.
    pub async fn nodes(&self, root: PathBuf) -> io::Result<Vec<super::Node>> {
        if self.listener.lock().await.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "cluster listener is not active",
            ));
        }
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                Registry::open(&root.join("cluster"), &identity)?
                    .listing(crate::host::boot_time()?.millis)
            })
            .await
    }
}

#[derive(Clone)]
struct Context {
    root: Arc<PathBuf>,
    identity: Arc<Identity>,
    operations: Operations,
    epoch: NonZeroU64,
    execution: Arc<OnceLock<crate::api::ExecutionHandle>>,
    attachments: Arc<super::attachments::Broker>,
    transport_peer: Option<control::Peer>,
    transport_protocol: Option<&'static str>,
    /// The client's certificate, for routes that authorize by its identity.
    certificate: Option<Arc<Vec<u8>>>,
    /// Whether this controller led its group when the connection was accepted.
    leading: bool,
    /// The leader's address, when this controller follows.
    leader: Option<String>,
}

async fn start(
    root: PathBuf,
    identity: Identity,
    operations: Operations,
    execution: Arc<OnceLock<crate::api::ExecutionHandle>>,
    attachments: Arc<super::attachments::Broker>,
) -> io::Result<Listener> {
    if let Some(expected) = identity.info.libp2p
        && cell_p2p::Identity::load(&root.join("peer"))?.peer_id() != expected
    {
        return Err(io::Error::other(
            "controller peer key differs from its retained cluster identity",
        ));
    }
    let controller = root.join("controller.db");
    let registry = operations
        .run(move || Replicated::open_registry(&controller).map_err(io::Error::other))
        .await?;
    crate::egress::protection::publish(&root, [], None)?;
    let mut network = super::p2p::Network::start(&root, &identity.info)?;
    let acceptor = TlsAcceptor::from(Arc::new(pki::server(&identity)?));
    let listener = if identity.info.control_transport == super::ControlTransport::Libp2p {
        None
    } else {
        Some(TcpListener::bind(identity.endpoint.0).await?)
    };
    let identity = Arc::new(identity);
    let root = Arc::new(root);
    let epoch_identity = Arc::clone(&identity);
    let epoch_root = Arc::clone(&root);
    let epoch = operations
        .run(move || {
            let controller = Replicated::open_registry(&epoch_root.join("controller.db"))
                .map_err(io::Error::other)?;
            if !controller.leader() {
                // Followers serve only controller traffic until they lead.
                return Ok(NonZeroU64::MIN);
            }
            match take_leadership(&epoch_root, &epoch_identity) {
                // A restarted controller can briefly believe it still leads.
                Err(error) if error.to_string().contains(crate::store::NOT_LEADER) => {
                    Ok(NonZeroU64::MIN)
                }
                result => result,
            }
        })
        .await?;
    let artifacts = Task(tokio::spawn(artifacts::run(root.as_ref().clone())));
    let context = Context {
        root,
        identity,
        operations,
        epoch,
        execution,
        attachments,
        transport_peer: None,
        transport_protocol: None,
        certificate: None,
        leading: false,
        leader: None,
    };
    let leadership = registry.leadership();
    let current = Arc::new(AtomicU64::new(epoch.get()));
    let mut leading = leadership.is_leader();
    let permits = Arc::new(Semaphore::new(32));
    let (stop, mut stopping) = oneshot::channel();
    let task = Task(tokio::spawn(async move {
        let mut clients = JoinSet::new();
        let mut changes = leadership.changes();
        let mut wanted = *changes.borrow_and_update();
        loop {
            tokio::select! {
                _=&mut stopping=>break,
                changed=changes.changed()=>{
                    if changed.is_err() { break; }
                    wanted = *changes.borrow_and_update();
                    if !wanted { leading=false; }
                }
                // A new leader fences the previous leader's worker sessions;
                // a failed attempt is retried while this controller leads.
                _=tokio::time::sleep(Duration::from_millis(250)), if wanted && !leading=>{
                    let (root,identity)=(Arc::clone(&context.root),Arc::clone(&context.identity));
                    match context.operations.run(move || take_leadership(&root,&identity)).await {
                        Ok(epoch)=>{ current.store(epoch.get(),Ordering::Release); leading=true; }
                        Err(error) if error.to_string().contains(crate::store::NOT_LEADER)=>{}
                        Err(error)=>eprintln!("controller leadership: {error}"),
                    }
                }
                result=accept_tcp(&listener)=>{
                    let Ok((stream,_))=result else { break };
                    let Ok(permit)=Arc::clone(&permits).try_acquire_owned() else { continue };
                    let acceptor=acceptor.clone();
                    let mut context=context.clone();
                    context.leading=leading;
                    context.leader=leadership.leader_address();
                    context.epoch=NonZeroU64::new(current.load(Ordering::Acquire)).unwrap_or(NonZeroU64::MIN);
                    clients.spawn(async move {
                        let _permit=permit;
                        let _=control::serve(stream,acceptor,context).await;
                    });
                }
                incoming=super::p2p::incoming(&mut network)=>{
                    let Some(incoming)=incoming else {break;};
                    if !incoming.management {continue;}
                    let protocol=match incoming.protocol.as_str() {
                        super::peers::CONTROL_PROTOCOL=>super::peers::CONTROL_PROTOCOL,
                        super::peers::BULK_PROTOCOL=>super::peers::BULK_PROTOCOL,
                        _=>continue,
                    };
                    let Ok(permit)=Arc::clone(&permits).try_acquire_owned() else {continue;};
                    let acceptor=acceptor.clone();
                    let mut context=context.clone();
                    context.leading=leading;
                    context.leader=leadership.leader_address();
                    context.epoch=NonZeroU64::new(current.load(Ordering::Acquire)).unwrap_or(NonZeroU64::MIN);
                    context.transport_peer=Some(control::Peer::new(incoming.peer));
                    context.transport_protocol=Some(protocol);
                    clients.spawn(async move {
                        let _permit=permit;
                        let _=control::serve(incoming.stream,acceptor,context).await;
                    });
                }
                _=clients.join_next(),if !clients.is_empty()=>{}
            }
        }
        clients.abort_all();
        while clients.join_next().await.is_some() {}
        if let Some(network) = network
            && let Err(error) = network.shutdown().await
        {
            eprintln!(
                "controller peer runtime cleanup: {}",
                error.to_string().chars().take(512).collect::<String>()
            );
        }
    }));
    Ok(Listener {
        _registry: registry,
        _artifacts: artifacts,
        stop: Some(stop),
        task,
    })
}

async fn serve_connection<T: crate::client::Stream + 'static>(
    stream: T,
    acceptor: TlsAcceptor,
    context: Context,
) -> io::Result<bool> {
    let stream = acceptor.accept(stream).await?;
    let leaf = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|values| values.first());
    let peer = leaf.map(|value| digest(value));
    let mut context = context;
    context.certificate = leaf.map(|value| Arc::new(value.to_vec()));
    // Only controllers reuse a connection, for their Raft and artifact
    // traffic; an idle one closes when no request header arrives in time.
    let controller =
        leaf.is_some_and(|value| controllers::authorize(&context.identity, value).is_ok());
    let upgraded = Arc::new(AtomicBool::new(false));
    let switched = Arc::clone(&upgraded);
    hyper::server::conn::http1::Builder::new()
        .keep_alive(controller)
        .timer(TokioTimer::new())
        .header_read_timeout(CONTROLLER_IDLE)
        .serve_connection(
            TokioIo::new(stream),
            service_fn(move |request| {
                let peer = peer.clone();
                let context = context.clone();
                let switched = Arc::clone(&switched);
                async move {
                    let response = handle(request, peer, context).await?;
                    if response.status() == StatusCode::SWITCHING_PROTOCOLS {
                        switched.store(true, Ordering::Release);
                    }
                    Ok::<_, Infallible>(response)
                }
            }),
        )
        .with_upgrades()
        .await
        .map_err(io::Error::other)?;
    Ok(upgraded.load(Ordering::Acquire))
}

async fn accept_tcp(listener: &Option<TcpListener>) -> io::Result<(TcpStream, SocketAddr)> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_drains_a_cancelled_request_before_releasing_metadata_ownership()
    -> io::Result<()> {
        let root = tempfile::tempdir()?;
        let socket = std::net::TcpListener::bind("127.0.0.1:0")?;
        let endpoint = Endpoint::try_from(socket.local_addr()?)?;
        drop(socket);
        let service = Arc::new(Service::default());
        service
            .initialize(
                root.path(),
                NodeId::new(),
                endpoint,
                crate::cluster::ControlTransport::Tcp,
            )
            .await?;
        let path = root.path().join("controller.db.registry");
        let connection = rusqlite::Connection::open(&path).map_err(io::Error::other)?;
        connection
            .execute_batch("BEGIN IMMEDIATE")
            .map_err(io::Error::other)?;
        let directory = root.path().to_owned();
        let issuing = Arc::clone(&service);
        let issuer = tokio::spawn(async move { issuing.token(directory, Role::Worker, 900).await });
        // SQLite shares file descriptors within a process, so the writer cannot
        // be observed directly; it is blocked behind the held write lock.
        tokio::time::sleep(Duration::from_millis(500)).await;
        if issuer.is_finished() {
            return Err(io::Error::other(
                "token writer finished while the registry was locked",
            ));
        }
        issuer.abort();
        let _ = issuer.await;
        let stopping = Arc::clone(&service);
        let shutdown = tokio::spawn(async move {
            stopping.shutdown().await;
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let prematurely_released = shutdown.is_finished();
        connection
            .execute_batch("ROLLBACK")
            .map_err(io::Error::other)?;
        shutdown.await.map_err(io::Error::other)?;
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let count: u32 = connection
                .query_row("SELECT count(*) FROM tokens", [], |r| r.get(0))
                .map_err(io::Error::other)?;
            if count == 1 {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(io::Error::other(
                    "cancelled writer never completed its accepted token",
                ));
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            !prematurely_released,
            "shutdown returned before its cancelled SQLite writer completed"
        );
        Ok(())
    }
}
