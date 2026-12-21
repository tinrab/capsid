use std::{
    sync::{Arc, OnceLock, PoisonError, RwLock},
    time::{Duration, Instant},
};

use capsid_attachment::{
    Broker, Operation, Target,
    direct::{Delegation, Held},
};
use capsid_authority::Authority;
use capsid_cluster_protocol::{
    BindRequest, Binding, Grant, RecoveryCertificate, RecoveryRequest, relay::Plan, sessions::Node,
};
use capsid_cluster_registry::{Moment, Registry, relay};
use capsid_controller::ExecutionHandle;
use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, ErrorLog},
    secret::Keyring,
};
use capsid_identity::{ControlTransport, Identity, Info};
use capsid_membership::p2p;
use capsid_model::{
    AgentTag, NodeId, ProjectId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_p2p::{Inspection, LocalReply, LocalRequest, PeerId};
use capsid_placement::node::NodeAddress;
use capsid_protocol::ContentDigest;
use capsid_proxy::{FenceReceipt, FenceRequest, Ownership, routes::fencing};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{sync::Mutex, task::JoinSet, time};
use tokio_util::sync::CancellationToken;

use crate::{
    ConfigurePeer,
    bootstrap::{initialize, open},
    controllers::{
        ControllerConnections,
        blobs::{self, Blob},
    },
    project_api::{ProjectApi, Slot},
    transport::{
        Operations,
        listener::{Listener, Shared},
    },
};

const MAX_PEER_STREAMS: usize = 32;

const PEER_UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

const PEER_CHECK_INTERVAL: Duration = Duration::from_secs(2);

const PEER_RUNTIME_TIMEOUT: Duration = Duration::from_secs(3);

static PEER_ERRORS: ErrorLog = ErrorLog::new("peer attachment");

pub struct Service {
    root: StateRoot,
    authority: Authority,
    identity: RwLock<Option<Arc<Identity>>>,
    pub attachments: Arc<Broker>,
    pub keyring: Keyring,
    listener: Mutex<Option<Listener>>,
    operations: Operations,
    execution: Arc<OnceLock<ExecutionHandle>>,
    api: Slot,
    peer_streams: Mutex<JoinSet<Result<()>>>,
    peer_stop: CancellationToken,
    controllers: Arc<ControllerConnections>,
}

impl Service {
    pub fn new(root: StateRoot, authority: Authority) -> Self {
        Self {
            controllers: Arc::new(ControllerConnections::new(&root)),
            root,
            authority,
            identity: RwLock::default(),
            attachments: Arc::default(),
            keyring: Keyring::default(),
            listener: Mutex::new(None),
            operations: Operations::default(),
            execution: Arc::new(OnceLock::new()),
            api: Slot::default(),
            peer_streams: Mutex::new(JoinSet::new()),
            peer_stop: CancellationToken::new(),
        }
    }

    #[cfg(test)]
    pub(crate) async fn initialize(
        &self,
        node: NodeId,
        endpoint: Endpoint,
        control_transport: ControlTransport,
    ) -> Result<Info> {
        self.start(node).await?;
        self.open(endpoint, control_transport).await
    }

    #[cfg(test)]
    pub(crate) fn authority(&self) -> &Authority {
        &self.authority
    }

    fn identity(&self) -> Result<Arc<Identity>> {
        self.identity
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
            .ok_or_else(|| Error::busy("the controller is starting"))
    }

    async fn registry<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Registry) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let identity = self.identity()?;
        let authority = self.authority.clone();
        self.operations
            .run(move || operation(&mut Registry::open(&authority, identity)?))
            .await
    }

    pub async fn peer_data(
        &self,
        proxy: NodeId,
        peer: PeerId,
        upgrade: OnUpgrade,
        permit: impl Send + 'static,
    ) -> Result<()> {
        let (authority, identity) = (self.authority.clone(), self.identity()?);
        let operations = self.operations.clone();
        let bound = proxy_peer(&operations, &authority, &identity, proxy, peer).await?;
        let mut remote = capsid_cluster_protocol::connect_destination(
            Some(&self.root.peer()),
            NodeAddress::Libp2p { peer },
            capsid_cluster_protocol::DATA_PROTOCOL,
        )
        .await?;
        let mut tasks = self.peer_streams.lock().await;
        while let Some(result) = tasks.try_join_next() {
            if let Err(error) = result.map_err(Error::from).flatten() {
                PEER_ERRORS.report(&error);
            }
        }

        if self.peer_stop.is_cancelled() || tasks.len() >= MAX_PEER_STREAMS {
            return Err(Error::busy("peer attachment bridge unavailable"));
        }

        let stop = self.peer_stop.clone();
        tasks.spawn(async move {
            let _permit = permit;
            let transfer = async {
                let upgraded =
                    capsid_host::with_deadline(PEER_UPGRADE_TIMEOUT, "peer upgrade", upgrade)
                        .await?
                        .map_err(capsid_cluster_protocol::HttpError::from)?;
                let mut local = TokioIo::new(upgraded);
                net::copy(&mut local, &mut remote).await?;
                Ok(())
            };
            let checking = async {
                loop {
                    time::sleep(PEER_CHECK_INTERVAL).await;
                    let current =
                        proxy_peer(&operations, &authority, &identity, proxy, peer).await?;
                    if current.binding.generation != bound.binding.generation
                        || current.actor != bound.actor
                    {
                        return Err(Error::denied("proxy peer binding or process changed"));
                    }
                }
            };
            tokio::select! {
                () = stop.cancelled() => Ok(()),
                result = transfer => result,
                result = checking => result,
            }
        });
        Ok(())
    }

    pub async fn configure_peer(&self, config: capsid_p2p::Config) -> Result<()> {
        if let Some(owner) = self.execution.get() {
            return owner.call(ConfigurePeer(Box::new(config))).await;
        }

        let root = self.root.clone();
        self.operations
            .run(move || p2p::install_peer_profile(&root, &config))
            .await
    }

    pub async fn peer_bindings(&self) -> Result<Vec<Binding>> {
        self.registry(|registry| registry.peer_bindings()).await
    }

    pub async fn replace_peer(&self, expected: PeerId, request: BindRequest) -> Result<Binding> {
        self.registry(move |registry| registry.replace_peer(expected, &request, UnixMillis::now()))
            .await
    }

    pub async fn recover_credentials(
        &self,
        request: RecoveryRequest,
    ) -> Result<RecoveryCertificate> {
        self.registry(move |registry| registry.recover_credentials(&request, UnixMillis::now()))
            .await
    }

    pub fn attach_execution(&self, owner: ExecutionHandle) {
        self.execution.get_or_init(|| owner);
    }

    // The project API that sandboxes' forwarded requests reach.
    pub fn attach_api(&self, api: Arc<dyn ProjectApi>) {
        *lock(&self.api) = Some(api);
    }

    pub fn detach_api(&self) {
        lock(&self.api).take();
    }

    pub async fn shutdown(&self) {
        self.peer_stop.cancel();
        self.peer_streams.lock().await.shutdown().await;
        let listener = self.listener.lock().await.take();
        if let Some(listener) = listener {
            listener.shutdown().await;
        }

        self.attachments.shutdown().await;
        self.operations.drain().await;
    }

    // Serves the cluster of this state directory, which the first start
    // creates, to the worker on this host and to the hosts it is open to.
    pub async fn start(&self, node: NodeId) -> Result<()> {
        let mut listener = self.listener.lock().await;
        let (root, authority) = (self.root.clone(), self.authority.clone());
        let identity = self
            .operations
            .run(move || initialize(&root, &authority, node))
            .await?;
        self.listen(&mut listener, identity).await
    }

    // Opens the cluster to other hosts at `endpoint`.
    pub async fn open(
        &self,
        endpoint: Endpoint,
        control_transport: ControlTransport,
    ) -> Result<Info> {
        let mut listener = self.listener.lock().await;
        let current = self.identity()?;
        let (root, authority) = (self.root.clone(), self.authority.clone());
        let identity = self
            .operations
            .run(move || open(&root, &authority, endpoint, control_transport))
            .await?;
        let info = identity.info.clone();
        if current.endpoint.is_none() {
            self.listen(&mut listener, identity).await?;
        }
        Ok(info)
    }

    async fn listen(&self, listener: &mut Option<Listener>, identity: Identity) -> Result<()> {
        let identity = Arc::new(identity);
        if let Some(previous) = listener.take() {
            previous.shutdown().await;
        }

        *self
            .identity
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(Arc::clone(&identity));
        *listener = Some(
            Listener::start(
                self.root.clone(),
                identity,
                Shared {
                    authority: self.authority.clone(),
                    operations: self.operations.clone(),
                    execution: Arc::clone(&self.execution),
                    api: Arc::clone(&self.api),
                    attachments: Arc::clone(&self.attachments),
                    keyring: self.keyring.clone(),
                    controllers: Arc::clone(&self.controllers),
                },
            )
            .await?,
        );
        Ok(())
    }

    // Waits until a majority of controllers holds a blob this one has.
    pub async fn replicate_blob(
        &self,
        project: ProjectId,
        digest: &ContentDigest,
        bytes: u64,
    ) -> Result<()> {
        let blob = Blob {
            project,
            digest,
            bytes,
        };
        blobs::replicate(&self.root, &self.authority, &self.controllers, blob).await
    }

    // Copies a blob that an object names to this controller, if it lacks it.
    pub async fn obtain_blob(
        &self,
        project: ProjectId,
        digest: &ContentDigest,
        bytes: u64,
    ) -> Result<()> {
        let blob = Blob {
            project,
            digest,
            bytes,
        };
        blobs::obtain(&self.root, &self.authority, &self.controllers, blob, None).await?;
        Ok(())
    }

    pub async fn info(&self) -> Result<Info> {
        self.registry(|registry| Ok(registry.identity.info.clone()))
            .await
    }

    // This controller's libp2p runtime, when it answers in time as the peer and
    // cluster `info` names.
    pub async fn peer_runtime(&self, info: &Info) -> Option<Box<Inspection>> {
        let query = async {
            let mut socket =
                capsid_p2p::connect_control(&self.root.peer(), &LocalRequest::Inspect).await?;
            capsid_p2p::receive_local::<LocalReply>(&mut socket).await
        };
        match time::timeout(PEER_RUNTIME_TIMEOUT, query).await {
            Ok(Ok(LocalReply::Inspected(inspection)))
                if Some(inspection.status.peer) == info.libp2p
                    && inspection
                        .status
                        .management
                        .as_ref()
                        .is_some_and(|management| management.domain == info.id.to_string()) =>
            {
                Some(inspection)
            }
            _ => None,
        }
    }

    pub async fn token(&self, role: Role, ttl: u32) -> Result<Grant> {
        self.registry(move |registry| registry.token(role, ttl, UnixMillis::now()))
            .await
    }

    pub async fn revoke(&self, node: NodeId) -> Result<()> {
        self.registry(move |registry| registry.revoke(node)).await?;
        self.attachments.revoke_node(node);
        Ok(())
    }

    pub async fn forget(&self, node: NodeId) -> Result<()> {
        self.registry(move |registry| registry.forget(node)).await?;
        self.attachments.revoke_node(node);
        Ok(())
    }

    pub async fn attachment_plan(&self, worker: NodeId) -> Result<Option<Plan>> {
        self.registry(move |registry| registry.select_relay(worker, Moment::now()?))
            .await
    }

    pub async fn delegate_attachment(
        &self,
        plan: Plan,
        target: Target,
        operation: Operation,
        held: Held,
    ) -> Result<Delegation> {
        let broker = Arc::clone(&self.attachments);
        let identity = self.identity()?;
        self.operations
            .run(move || broker.delegate(&identity, plan, target, operation, held))
            .await
    }

    pub async fn relays(&self) -> Result<Vec<relay::Inspection>> {
        self.registry(|registry| registry.relays(Moment::now()?))
            .await
    }

    pub async fn proxy_ownership(&self, node: NodeId) -> Result<Ownership> {
        self.registry(move |registry| fencing::inspect(registry, node))
            .await
    }

    pub async fn fence_proxy(&self, node: NodeId, request: FenceRequest) -> Result<FenceReceipt> {
        self.registry(move |registry| fencing::fence(registry, node, request, Instant::now()))
            .await
    }

    pub async fn nodes(&self) -> Result<Vec<Node>> {
        if self.listener.lock().await.is_none() {
            return Err(Error::busy("cluster listener is not active"));
        }
        self.registry(|registry| registry.listing(capsid_host::boot_time()?.ms))
            .await
    }
}

// The proxy's binding to a peer, and the agent process that holds it.
struct ProxyPeer {
    binding: Binding,
    actor: AgentTag,
}

async fn proxy_peer(
    operations: &Operations,
    authority: &Authority,
    identity: &Arc<Identity>,
    proxy: NodeId,
    peer: PeerId,
) -> Result<ProxyPeer> {
    let (authority, identity) = (authority.clone(), Arc::clone(identity));
    operations
        .run(move || {
            let registry = Registry::open(&authority, identity)?;
            let now = Moment::now()?;
            let binding = registry.binding_for_peer(peer, now.wall)?;
            if binding.role != Role::Proxy || binding.node != proxy {
                return Err(Error::denied(
                    "peer attachment destination is not an enrolled proxy",
                ));
            }

            let actor = relay::peer_actor(&registry.connection, proxy, peer, now)?;
            Ok(ProxyPeer { binding, actor })
        })
        .await
}

#[cfg(test)]
mod tests {
    use capsid_authority::registry_path;
    use capsid_core::testing::Result;
    use capsid_host::testing::free_address;

    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_shutdown_drains_a_cancelled_request_before_releasing_metadata_ownership() -> Result
    {
        let root = tempfile::tempdir()?;
        let state = StateRoot::new(root.path());
        let endpoint = Endpoint::try_from(free_address()?)?;
        let service = Arc::new(Service::new(
            state.clone(),
            Authority::isolated(&state.controller_db())?,
        ));
        service.start(NodeId::new()).await?;
        service.open(endpoint, ControlTransport::Tcp).await?;
        let path = registry_path(&state.controller_db());
        let connection = rusqlite::Connection::open(&path)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        let issuing = Arc::clone(&service);
        let issuer = tokio::spawn(async move { issuing.token(Role::Worker, 900).await });
        // SQLite shares file descriptors within a process, so the writer cannot
        // be observed directly; it is blocked behind the held write lock.
        time::sleep(Duration::from_millis(500)).await;
        if issuer.is_finished() {
            return Err("token writer finished while the registry was locked".into());
        }
        issuer.abort();
        let _ = issuer.await;
        let stopping = Arc::clone(&service);
        let shutdown = tokio::spawn(async move {
            stopping.shutdown().await;
        });
        time::sleep(Duration::from_millis(30)).await;
        let prematurely_released = shutdown.is_finished();
        connection.execute_batch("ROLLBACK")?;
        shutdown.await?;
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let count: u32 =
                connection.query_row("SELECT count(*) FROM tokens", [], |r| r.get(0))?;
            if count == 1 {
                break;
            }
            if Instant::now() >= deadline {
                return Err("cancelled writer never completed its accepted token".into());
            }
            time::sleep(Duration::from_millis(2)).await;
        }
        assert!(
            !prematurely_released,
            "shutdown returned before its cancelled SQLite writer completed"
        );
        Ok(())
    }
}
