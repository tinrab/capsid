use std::{
    path::PathBuf,
    sync::{Arc, OnceLock},
    time::Duration,
};

use capsid_host::{
    StateLayout,
    net::{self, ErrorLog},
};
use capsid_identity::{ControlTransport, Identity, Info, private_read};
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_p2p::PeerId;
use capsid_store::{Authority, node::NodeAddress};
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use super::{Operations, listener::Listener};
use capsid_attachment::{Broker, Operation, Target, direct::{Delegation, Held}};
use crate::cluster::{ConfigurePeer, initialize};
use capsid_proxy::{self as proxy, FenceReceipt, FenceRequest, Ownership, relay};
use capsid_controller::ExecutionHandle;
use capsid_cluster_registry::Registry;
use capsid_membership::{p2p, peers};
use capsid_cluster_protocol::{Grant, sessions::Node, RecoveryCertificate, RecoveryRequest, present};
use capsid_error::{Error, Result};

const MAX_PEER_STREAMS: usize = 32;

const PEER_UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

const PEER_CHECK_INTERVAL: Duration = Duration::from_secs(2);

static PEER_ERRORS: ErrorLog = ErrorLog::new("peer attachment");

pub struct Service {
    root: PathBuf,
    authority: Authority,
    identity: OnceLock<Arc<Identity>>,
    pub(crate) attachments: Arc<Broker>,
    listener: Mutex<Option<Listener>>,
    operations: Operations,
    execution: Arc<OnceLock<ExecutionHandle>>,
    peer_streams: Mutex<JoinSet<Result<()>>>,
    peer_stop: CancellationToken,
}

impl Service {
    pub(crate) fn new(root: PathBuf, authority: Authority) -> Self {
        Self {
            root,
            authority,
            identity: OnceLock::new(),
            attachments: Arc::default(),
            listener: Mutex::new(None),
            operations: Operations::default(),
            execution: Arc::new(OnceLock::new()),
            peer_streams: Mutex::new(JoinSet::new()),
            peer_stop: CancellationToken::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn authority(&self) -> &Authority {
        &self.authority
    }

    // The committed identity never changes, so it is read once and kept.
    fn identity(&self) -> Result<Arc<Identity>> {
        if let Some(identity) = self.identity.get() {
            return Ok(Arc::clone(identity));
        }

        let identity = Arc::new(Identity::load(&self.root)?);
        Ok(Arc::clone(self.identity.get_or_init(|| identity)))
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

    pub(crate) async fn peer_data(
        &self,
        proxy: NodeId,
        peer: PeerId,
        upgrade: OnUpgrade,
        permit: OwnedSemaphorePermit,
    ) -> Result<()> {
        let (authority, identity) = (self.authority.clone(), self.identity()?);
        let lookup = move || {
            let (authority, identity) = (authority.clone(), Arc::clone(&identity));
            move || {
                let registry = Registry::open(&authority, identity)?;
                let binding = registry.binding_for_peer(peer, UnixMillis::now())?;
                if binding.role != Role::Proxy || binding.node != proxy {
                    return Err(Error::denied(
                        "peer attachment destination is not an enrolled proxy",
                    ));
                }

                let actor = capsid_cluster_registry::relay::peer_actor(&registry.connection, proxy, peer)?;
                Ok((binding, actor))
            }
        };
        let bound = self.operations.run(lookup()).await?;
        let mut remote = capsid_cluster_protocol::connect_destination(
            Some(&self.root.peer_directory()),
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
        let operations = self.operations.clone();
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
                    tokio::time::sleep(PEER_CHECK_INTERVAL).await;
                    let current = operations.run(lookup()).await?;
                    if current.0.generation != bound.0.generation || current.1 != bound.1 {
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

    pub(crate) async fn configure_peer(&self, config: capsid_p2p::Config) -> Result<()> {
        let owner = self.execution.get().cloned();
        let root = self.root.clone();
        self.operations
            .run(move || match owner {
                Some(owner) => owner.call_blocking(ConfigurePeer(Box::new(config))),
                None => p2p::install_peer_profile(&root, &config),
            })
            .await
    }

    pub(crate) async fn peer_bindings(&self) -> Result<Vec<peers::Binding>> {
        self.registry(|registry| registry.peer_bindings()).await
    }

    pub(crate) async fn replace_peer(
        &self,
        expected: PeerId,
        request: peers::BindRequest,
    ) -> Result<peers::Binding> {
        self.registry(move |registry| registry.replace_peer(expected, &request, UnixMillis::now()))
            .await
    }

    pub(crate) async fn recover_credentials(
        &self,
        request: RecoveryRequest,
    ) -> Result<RecoveryCertificate> {
        self.registry(move |registry| registry.recover_credentials(&request, UnixMillis::now()))
            .await
    }

    pub(crate) fn attach_execution(&self, owner: ExecutionHandle) {
        self.execution.get_or_init(|| owner);
    }

    pub(crate) async fn shutdown(&self) {
        self.peer_stop.cancel();
        self.peer_streams.lock().await.shutdown().await;
        if let Some(listener) = self.listener.lock().await.take() {
            listener.shutdown().await;
        }

        self.attachments.shutdown().await;
        self.operations.drain().await;
    }

    pub(crate) async fn initialize(
        &self,
        node: NodeId,
        endpoint: Endpoint,
        control_transport: ControlTransport,
    ) -> Result<Info> {
        let mut guard = self.listener.lock().await;
        let (root, authority) = (self.root.clone(), self.authority.clone());
        let identity = self
            .operations
            .run(move || initialize(&root, &authority, node, endpoint, control_transport))
            .await?;
        let identity = Arc::clone(self.identity.get_or_init(|| Arc::new(identity)));
        let info = identity.info.clone();
        if guard.is_none() {
            *guard = Some(
                Listener::start(
                    self.root.clone(),
                    self.authority.clone(),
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

    pub(crate) async fn resume(&self, node: NodeId) -> Result<()> {
        for path in [self.root.cluster_identity(), self.root.cluster_bootstrap()] {
            if present(&path)? {
                let identity: Identity = private_read(&path)?;
                self.initialize(node, identity.endpoint, identity.info.control_transport)
                    .await?;
                return Ok(());
            }
        }

        if Registry::initialized(&self.root)? {
            return Err(Error::conflict(
                "cluster signing identity is missing; restore it before restarting this controller",
            ));
        }
        Ok(())
    }

    pub(crate) async fn info(&self) -> Result<Info> {
        self.registry(|registry| Ok(registry.identity.info.clone()))
            .await
    }

    pub(crate) async fn token(&self, role: Role, ttl: u32) -> Result<Grant> {
        self.registry(move |registry| registry.token(role, ttl, UnixMillis::now()))
            .await
    }

    pub(crate) async fn revoke(&self, node: NodeId) -> Result<()> {
        self.registry(move |registry| registry.revoke(node)).await
    }

    pub(crate) async fn forget(&self, node: NodeId) -> Result<()> {
        self.registry(move |registry| registry.forget(node)).await
    }

    pub(crate) async fn attachment_plan(&self, worker: NodeId) -> Result<Option<capsid_cluster_protocol::relay::Plan>> {
        self.registry(move |registry| capsid_cluster_registry::relay::select(registry, worker))
            .await
    }

    pub(crate) async fn delegate_attachment(
        &self,
        plan: capsid_cluster_protocol::relay::Plan,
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

    pub(crate) async fn relays(&self) -> Result<Vec<capsid_cluster_registry::relay::Inspection>> {
        self.registry(|registry| capsid_cluster_registry::relay::inspect(registry)).await
    }

    pub(crate) async fn proxy_ownership(&self, node: NodeId) -> Result<Ownership> {
        self.registry(move |registry| proxy::routes::fencing::inspect(registry, node))
            .await
    }

    pub(crate) async fn fence_proxy(
        &self,
        node: NodeId,
        request: FenceRequest,
    ) -> Result<FenceReceipt> {
        self.registry(move |registry| proxy::routes::fencing::fence(registry, node, request))
            .await
    }

    pub(crate) async fn nodes(&self) -> Result<Vec<Node>> {
        if self.listener.lock().await.is_none() {
            return Err(Error::busy("cluster listener is not active"));
        }
        self.registry(|registry| registry.listing(capsid_host::boot_time()?.ms))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing;
    use capsid_host::testing::free_address;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_shutdown_drains_a_cancelled_request_before_releasing_metadata_ownership()
    -> testing::Result {
        let root = tempfile::tempdir()?;
        let endpoint = Endpoint::try_from(free_address()?)?;
        let service = Arc::new(Service::new(
            root.path().to_owned(),
            Authority::isolated(&root.path().controller_db())?,
        ));
        service
            .initialize(NodeId::new(), endpoint, ControlTransport::Tcp)
            .await?;
        let path = root.path().join("controller.db.registry");
        let connection = rusqlite::Connection::open(&path)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        let issuing = Arc::clone(&service);
        let issuer = tokio::spawn(async move { issuing.token(Role::Worker, 900).await });
        // SQLite shares file descriptors within a process, so the writer cannot
        // be observed directly; it is blocked behind the held write lock.
        tokio::time::sleep(Duration::from_millis(500)).await;
        if issuer.is_finished() {
            return Err("token writer finished while the registry was locked".into());
        }
        issuer.abort();
        let _ = issuer.await;
        let stopping = Arc::clone(&service);
        let shutdown = tokio::spawn(async move {
            stopping.shutdown().await;
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        let prematurely_released = shutdown.is_finished();
        connection.execute_batch("ROLLBACK")?;
        shutdown.await?;
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let count: u32 =
                connection.query_row("SELECT count(*) FROM tokens", [], |r| r.get(0))?;
            if count == 1 {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err("cancelled writer never completed its accepted token".into());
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
