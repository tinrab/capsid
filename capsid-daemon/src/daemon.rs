use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use capsid_api as api;
use capsid_artifact::ArtifactCache;
use capsid_authority::Authority;
use capsid_cluster::{
    ControllerConnections, RaftPeers, Service, agent::HostWorker, finish_replacement,
};
use capsid_controller::{Admission, Channel, Core};
use capsid_core::{ErrorReport as _, diagnostic, thread::JoinExt as _, throttle::Every};
use capsid_dataset as dataset;
use capsid_edge::Listen;
use capsid_error::{Error, Result};
use capsid_host::{
    FileLock, ServiceTask, Shutdown, StateRoot,
    secret::{Keyring, SealingKey},
};
use capsid_model::RuntimeMode;
use capsid_preparation::{
    self as preparation, BuilderConcurrency,
    pruning::Pruner,
    pull::{self, Puller},
};
use capsid_recovery as recovery;
use capsid_registry::RegistryOptions;
use capsid_runtime::Drivers;
use capsid_store::ControllerStore;
use capsid_worker::{Host, HostBudget};
use capsid_worker_journal::WorkerJournal;
use capsid_workload::{autoscale, publishers::Publishers};
use capsid_workspace_host as workspace;
use tokio::{runtime, sync::Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    actor::{Actor, DURABLE_INTERVAL, PURGE_INTERVAL, REAP_INTERVAL, SWEEP_INTERVAL},
    conversion::to_usize,
    host::{Runtime, RuntimeOptions},
    keyring,
};

// What a controller daemon starts from.
pub struct Config {
    pub state_dir: StateRoot,

    pub runtime: RuntimeOptions,

    pub socket: PathBuf,

    pub seal_file: Option<PathBuf>,

    pub builder_concurrency: BuilderConcurrency,

    // Registries pulled over plain HTTP on loopback, and extra CA files.
    pub registry_http_loopback: Vec<String>,

    pub registry_ca: Vec<PathBuf>,

    pub api_listen: Option<SocketAddr>,

    pub ssh_listen: Option<SocketAddr>,

    // Whether the host also runs a worker beside its controller.
    pub worker: bool,

    // The edge of that worker.
    pub edge: Option<Listen>,

    // The MCP tools the API serves over HTTP, which live in the binary.
    pub mcp: Arc<dyn api::Mcp>,
}

// Why the daemon ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    Stopped,

    // A write of its controller went without an answer; a restart applies the
    // committed log again.
    Poisoned,
}

pub async fn serve(config: Config) -> Result<Exit> {
    let Config {
        state_dir,
        runtime,
        socket,
        seal_file,
        builder_concurrency,
        registry_http_loopback,
        registry_ca,
        api_listen,
        ssh_listen,
        worker,
        edge,
        mcp,
    } = config;
    let Runtime {
        host,
        guest_assets,
        image_storage,
        dataset_storage,
    } = runtime.resolve(state_dir)?;
    let registry = pull::registry_options(registry_http_loopback, &registry_ca)?;
    let lock = lock_state(&host.root)?;
    let root = StateRoot::new(fs::canonicalize(&host.root)?);
    finish_replacement(&root)?;
    // A controller without a worker keeps checkpoints too.
    capsid_host::atomic_json(&root.storage_options(), &host.storage)?;
    let mode = host.mode;
    let seal_file = load_seal_file(seal_file.as_deref(), &root)?;
    recovery::check(&root)?;
    let node = WorkerJournal::open(&root.worker_db())?.node_id()?;
    let authority = Authority::start(
        &root.controller_db(),
        RaftPeers(Arc::new(ControllerConnections::new(&root))),
    )?;
    let mut store = ControllerStore::open(&authority)?;
    let leadership = authority.leadership();
    let cluster = Arc::new(Service::new(root.clone(), authority.clone()));
    let keyring = cluster.keyring.clone();
    keyring.configure_seal_file(seal_file);
    // A seal file that does not fit the keyring stops the daemon here rather
    // than leaving it sealed.
    let leading = store.is_leader();
    keyring::unseal(&mut store, &keyring, leading)?;
    let drivers = host.drivers.clone();
    let budget = HostBudget::open(&root)?;
    let admission = Admission::new(root.clone(), budget.clone(), host.network.dns_upstream);
    let cache = ArtifactCache::create(&root, image_storage)?;
    dataset::limit(&root, dataset_storage)?;
    let controllers = Controllers::open(
        &root,
        mode,
        drivers,
        guest_assets.as_deref(),
        builder_concurrency,
        registry,
    )?
    .recover(&store)?;
    let listener = api::bind(&socket).await?;
    let mut shutdown = Shutdown::listen()?;
    cluster.start(node).await?;
    let (controller, receiver) = Channel::create();
    let commits = store.commits();
    cluster.attach_execution(controller.execution(Arc::clone(&commits)));
    let actor = controllers.into_actor(root.clone(), store, admission, keyring.clone(), &cluster);
    let actor = thread::spawn(move || actor.run(receiver));
    let uploads = Arc::new(Semaphore::new(to_usize(
        api::UPLOAD_CONCURRENCY,
        "upload concurrency",
    )?));
    let host = Host {
        root: root.clone(),
        ..host
    };
    let worker = if worker {
        HostWorker::open(host, edge, budget).await?
    } else {
        None
    }
    .map(HostWorker::start);
    let failed = worker
        .as_ref()
        .map_or_else(CancellationToken::new, ServiceTask::finished);
    let stopping = authority.clone();
    let poisoned = authority.clone();
    let replaced = authority.clone();
    let result = api::serve(
        listener,
        api::Config {
            root,
            mode,
            cluster: Arc::clone(&cluster),
            controller,
            cache,
            commits,
            uploads: Arc::clone(&uploads),
            keyring,
            leadership,
            api_listen,
            ssh_listen,
            mcp,
        },
        async move {
            tokio::select! {
                () = shutdown.requested() => {}
                () = failed.cancelled() => {}
                () = replaced.replaced() => {}
                () = poisoned.poisoned() => {
                    diagnostic::error!(
                        "a write of this controller went without an answer; \
                         the daemon exits so that a restart applies the committed log again"
                    );
                }
            }
            stopping.stop();
        },
    )
    .await;
    // The worker tells its controller that it leaves, so it goes first.
    let worked = match worker {
        Some(worker) => worker.shutdown().await,
        None => Ok(()),
    };
    cluster.shutdown().await;
    drain(&uploads, &socket, actor).await?;
    let poisoned = authority.is_poisoned();
    let replaced = authority.check_replaced();
    drop(authority);
    drop(lock);
    // What else failed while stopping failed for want of the group.
    replaced?;
    let stopped = result.and(worked);
    if !poisoned {
        stopped?;
        return Ok(Exit::Stopped);
    }

    // What failed while stopping failed on the databases it can't trust.
    if let Err(error) = stopped {
        diagnostic::warning!("stopping: {}", error.report());
    }
    Ok(Exit::Poisoned)
}

struct Controllers {
    images: preparation::Controller,

    publishers: Publishers,

    pulls: Puller,

    pruner: Pruner,
}

impl Controllers {
    fn open(
        root: &StateRoot,
        mode: RuntimeMode,
        drivers: Drivers,
        guest_assets: Option<&Path>,
        builder_concurrency: BuilderConcurrency,
        registry: RegistryOptions,
    ) -> Result<Self> {
        let executable = drivers.executable.clone();
        let images =
            preparation::Controller::open(root, mode, drivers, guest_assets, builder_concurrency)?;
        let publishers = Publishers::open(root, mode, executable)?;
        let pulls = Puller::open(root, registry)?;
        let pruner = Pruner::open(root)?;
        Ok(Self {
            images,
            publishers,
            pulls,
            pruner,
        })
    }

    fn recover(mut self, store: &ControllerStore) -> Result<Self> {
        self.pruner.recover(store, &mut self.images)?;
        Ok(self)
    }

    fn into_actor(
        self,
        root: StateRoot,
        store: ControllerStore,
        admission: Admission,
        keyring: Keyring,
        cluster: &Service,
    ) -> Actor {
        let workspaces = workspace::Controller::new(
            runtime::Handle::current(),
            Arc::clone(&cluster.attachments),
        );
        Actor {
            core: Core {
                root,
                store,
                admission,
                images: self.images,
                pulls: self.pulls,
                pruner: self.pruner,
                pool_claims: capsid_controller::PoolClaimWaiters::default(),
                failures: capsid_controller::Failures::default(),
                keyring,
                challenges: Default::default(),
            },
            publishers: self.publishers,
            workspaces,
            autoscale: autoscale::Controller::new(),
            turn: Default::default(),
            sealing: Default::default(),
            leading: false,
            swept: Every::new(SWEEP_INTERVAL),
            bundles_swept: Every::new(capsid_bundle::SWEEP_INTERVAL),
            reaped: Every::new(REAP_INTERVAL),
            purged: Every::new(PURGE_INTERVAL),
            durables: Every::new(DURABLE_INTERVAL),
            contacts: Default::default(),
            issuers: Default::default(),
            certificates: Default::default(),
            addresses: Default::default(),
        }
    }
}

async fn drain(
    uploads: &Arc<Semaphore>,
    socket: &Path,
    actor: thread::JoinHandle<()>,
) -> Result<()> {
    // A cancelled handler can leave a blocking cache reservation or fallocate
    // task running. Keep the daemon lock until those tasks relinquish their
    // permits, so a replacement daemon cannot forget their future disk budget.
    // no-slop-allow: no-discarded-error -- the acquire error says only that the semaphore closed, which the message states
    let _uploads_drained = Arc::clone(uploads)
        .acquire_many_owned(api::UPLOAD_CONCURRENCY)
        .await
        .map_err(|_| Error::internal("upload admission stopped before shutdown drain"))?;
    let _ = fs::remove_file(socket);
    Ok(actor.join_named("control worker")?)
}

fn lock_state(root: &StateRoot) -> Result<FileLock> {
    capsid_host::lock_state(root)?
        .ok_or_else(|| Error::busy("another daemon owns this state directory"))
}

fn load_seal_file(path: Option<&Path>, root: &StateRoot) -> Result<Option<SealingKey>> {
    let Some(path) = path else {
        return Ok(None);
    };
    if fs::canonicalize(path)?.starts_with(root) {
        return Err(Error::invalid(
            "the seal file must be outside the node state directory",
        ));
    }
    Ok(Some(SealingKey::load(path)?))
}
