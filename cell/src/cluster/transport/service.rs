use std::{
    path::{Path, PathBuf},
    sync::{Arc, OnceLock},
    time::Duration,
};

use cell_model::NodeId;
use cell_p2p::PeerId;
use hyper::upgrade::OnUpgrade;
use hyper_util::rt::TokioIo;
use tokio::{
    sync::{Mutex, OwnedSemaphorePermit},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use cell_model::cluster::{Endpoint, Role};

use super::{Operations, listener::Listener};
use crate::{
    api::ExecutionHandle,
    attachment::{Operation, Target},
    cluster::{
        ControlTransport, Grant, Identity, Info, Node, RecoveryCertificate,
        RecoveryRequest, attachments::{Broker, direct::Delegation},
        initialize, now, p2p, peers, present, private_read,
        proxy::{self, FenceReceipt, FenceRequest, Ownership, relay},
        registry::Registry,
    },
    error::{Error, Result},
    host,
    net::ErrorLog,
    node::NodeAddress,
};

const MAX_PEER_STREAMS: usize = 32;

const PEER_UPGRADE_TIMEOUT: Duration = Duration::from_secs(5);

const PEER_CHECK_INTERVAL: Duration = Duration::from_secs(2);

static PEER_ERRORS: ErrorLog = ErrorLog::new("peer attachment");

pub struct Service {
    pub(crate) attachments: Arc<Broker>,
    listener: Mutex<Option<Listener>>,
    operations: Operations,
    execution: Arc<OnceLock<ExecutionHandle>>,
    peer_streams: Mutex<JoinSet<Result<()>>>,
    peer_stop: CancellationToken,
}

impl Default for Service {
    fn default() -> Self {
        Self {
            attachments: Arc::default(),
            listener: Mutex::new(None),
            operations: Operations::default(),
            execution: Arc::new(OnceLock::new()),
            peer_streams: Mutex::new(JoinSet::new()),
            peer_stop: CancellationToken::new(),
        }
    }
}

pub(crate) fn identity(root: &Path) -> Result<Identity> {
    let value: Identity = private_read(&root.join("cluster/identity.json"))?;
    value.info.validate()?;
    Registry::open(&root.join("cluster"), &value)?;
    Ok(value)
}

impl Service {
    async fn registry<T: Send + 'static>(
        &self,
        root: PathBuf,
        operation: impl FnOnce(&mut Registry<'_>) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        self.operations
            .run(move || {
                let identity = identity(&root)?;
                operation(&mut Registry::open(&root.join("cluster"), &identity)?)
            })
            .await
    }

    pub(crate) async fn peer_data(
        &self,
        root: PathBuf,
        proxy: NodeId,
        peer: PeerId,
        upgrade: OnUpgrade,
        permit: OwnedSemaphorePermit,
    ) -> Result<()> {
        let lookup = move |root: PathBuf| {
            move || {
                let identity = identity(&root)?;
                let registry = Registry::open(&root.join("cluster"), &identity)?;
                let binding = registry.binding_for_peer(peer, now()?)?;
                if binding.role != Role::Proxy || binding.node != proxy {
                    return Err(Error::denied(
                        "peer attachment destination is not an enrolled proxy",
                    ));
                }

                let actor = relay::peer_actor(&registry.connection, proxy, peer)?;
                Ok((binding, actor))
            }
        };
        let bound = self.operations.run(lookup(root.clone())).await?;
        let mut remote = p2p::connect_destination(
            Some(&p2p::local_directory(&root)),
            NodeAddress::Libp2p { peer },
            peers::DATA_PROTOCOL,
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
                let upgraded = host::with_deadline(PEER_UPGRADE_TIMEOUT, "peer upgrade", upgrade)
                    .await?
                    .map_err(super::HttpError::from)?;
                let mut local = TokioIo::new(upgraded);
                tokio::io::copy_bidirectional(&mut local, &mut remote).await?;
                Ok(())
            };
            let checking = async {
                loop {
                    tokio::time::sleep(PEER_CHECK_INTERVAL).await;
                    let current = operations.run(lookup(root.clone())).await?;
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

    pub async fn configure_peer(&self, root: PathBuf, config: cell_p2p::Config) -> Result<()> {
        let owner = self.execution.get().cloned();
        self.operations
            .run(move || match owner {
                Some(owner) => Ok(owner.configure_peer(config)?),
                None => p2p::install_peer_profile(&root, &config),
            })
            .await
    }

    pub async fn peer_bindings(&self, root: PathBuf) -> Result<Vec<peers::Binding>> {
        self.registry(root, |registry| registry.peer_bindings())
            .await
    }

    pub async fn replace_peer(
        &self,
        root: PathBuf,
        expected: PeerId,
        request: peers::BindRequest,
    ) -> Result<peers::Binding> {
        self.registry(root, move |registry| {
            registry.replace_peer(expected, &request, now()?)
        })
        .await
    }

    pub async fn recover_credentials(
        &self,
        root: PathBuf,
        request: RecoveryRequest,
    ) -> Result<RecoveryCertificate> {
        self.registry(root, move |registry| {
            registry.recover_credentials(&request, now()?)
        })
        .await
    }

    pub(crate) fn attach_execution(&self, owner: ExecutionHandle) {
        self.execution.get_or_init(|| owner);
    }

    pub async fn shutdown(&self) {
        self.peer_stop.cancel();
        self.peer_streams.lock().await.shutdown().await;
        if let Some(listener) = self.listener.lock().await.take() {
            listener.shutdown().await;
        }

        self.attachments.shutdown().await;
        self.operations.drain().await;
    }

    pub async fn initialize(
        &self,
        root: &Path,
        node: NodeId,
        endpoint: Endpoint,
        control_transport: ControlTransport,
    ) -> Result<Info> {
        let mut guard = self.listener.lock().await;
        let directory = root.to_owned();
        let identity = self
            .operations
            .run(move || initialize(&directory, node, endpoint, control_transport))
            .await?;
        let info = identity.info.clone();
        if guard.is_none() {
            *guard = Some(
                Listener::start(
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

    pub async fn resume(&self, root: &Path, node: NodeId) -> Result<()> {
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
            return Err(Error::conflict(
                "cluster signing identity is missing; restore it before restarting this controller",
            ));
        }
        Ok(())
    }

    pub async fn info(&self, root: PathBuf) -> Result<Info> {
        self.operations
            .run(move || identity(&root).map(|value| value.info))
            .await
    }

    pub async fn token(&self, root: PathBuf, role: Role, ttl: u32) -> Result<Grant> {
        self.registry(root, move |registry| registry.token(role, ttl, now()?))
            .await
    }

    pub async fn revoke(&self, root: PathBuf, node: NodeId) -> Result<()> {
        self.registry(root, move |registry| registry.revoke(node))
            .await
    }

    pub(crate) async fn attachment_plan(
        &self,
        root: PathBuf,
        worker: NodeId,
    ) -> Result<Option<relay::Plan>> {
        self.registry(root, move |registry| relay::select(registry, worker))
            .await
    }

    pub(crate) async fn delegate_attachment(
        &self,
        root: PathBuf,
        plan: relay::Plan,
        target: Target,
        operation: Operation,
        scope: Box<dyn Send>,
    ) -> Result<Delegation> {
        let broker = Arc::clone(&self.attachments);
        self.operations
            .run(move || broker.delegate(&identity(&root)?, plan, target, operation, scope))
            .await
    }

    pub async fn relays(&self, root: PathBuf) -> Result<Vec<relay::Inspection>> {
        self.registry(root, |registry| relay::inspect(registry))
            .await
    }

    pub async fn proxy_ownership(&self, root: PathBuf, node: NodeId) -> Result<Ownership> {
        self.registry(root, move |registry| {
            proxy::routes::fencing::inspect(registry, node)
        })
        .await
    }

    pub async fn fence_proxy(
        &self,
        root: PathBuf,
        node: NodeId,
        request: FenceRequest,
    ) -> Result<FenceReceipt> {
        self.registry(root, move |registry| {
            proxy::routes::fencing::fence(registry, node, request)
        })
        .await
    }

    pub async fn nodes(&self, root: PathBuf) -> Result<Vec<Node>> {
        if self.listener.lock().await.is_none() {
            return Err(Error::busy("cluster listener is not active"));
        }
        self.registry(root, |registry| registry.listing(host::boot_time()?.ms))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{testing, testing::free_address};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_shutdown_drains_a_cancelled_request_before_releasing_metadata_ownership()
    -> testing::Result {
        let root = tempfile::tempdir()?;
        let endpoint = Endpoint::try_from(free_address()?)?;
        let service = Arc::new(Service::default());
        service
            .initialize(root.path(), NodeId::new(), endpoint, ControlTransport::Tcp)
            .await?;
        let path = root.path().join("controller.db.registry");
        let connection = rusqlite::Connection::open(&path)?;
        connection.execute_batch("BEGIN IMMEDIATE")?;
        let directory = root.path().to_owned();
        let issuing = Arc::clone(&service);
        let issuer = tokio::spawn(async move { issuing.token(directory, Role::Worker, 900).await });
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
