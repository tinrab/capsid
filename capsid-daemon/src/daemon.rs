use std::{
    env, fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use capsid_api as api;
use capsid_artifact::ArtifactCache;
use capsid_attempt::private_network::GatewayKind;
use capsid_authority::Authority;
use capsid_cluster::{
    self as cluster, Service,
    controllers::{ControllerConnections, RaftPeers},
};
use capsid_controller::{Channel, Core};
use capsid_core::{thread::JoinExt as _, throttle::Every, units::MIB};
use capsid_error::{Error, Result};
use capsid_guest_gateway::gateway::{Endpoint as GuestEndpoint, Service as GuestGateway};
use capsid_host::{
    FileLock, Shutdown, StateRoot,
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
use capsid_volume as volume;
use capsid_worker::{
    Host, PrivateGateway, Worker, WorkerConfig,
    management::{self, Disposal},
};
use capsid_workload::{autoscale, publishers::Publishers};
use capsid_workspace_host::{
    self as workspace,
    gateway::{Endpoint as WorkspaceEndpoint, Service as WorkspaceGateway},
};
use tokio::{runtime, sync::Semaphore};

use crate::{
    actor::{Actor, DURABLE_INTERVAL, PURGE_INTERVAL, REAP_INTERVAL},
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

    pub cache_limit_mib: Option<u64>,

    pub builder_concurrency: BuilderConcurrency,

    // Registries pulled over plain HTTP on loopback, and extra CA files.
    pub registry_http_loopback: Vec<String>,

    pub registry_ca: Vec<PathBuf>,

    pub api_listen: Option<SocketAddr>,
}

pub async fn serve(config: Config) -> Result<()> {
    let Config {
        state_dir,
        runtime,
        socket,
        seal_file,
        cache_limit_mib,
        builder_concurrency,
        registry_http_loopback,
        registry_ca,
        api_listen,
    } = config;
    let Runtime { host, guest_assets } = runtime.resolve(state_dir)?;
    let cache_limit_bytes = cache_limit_mib
        .map(|mib| {
            mib.checked_mul(MIB)
                .filter(|bytes| *bytes > 0)
                .ok_or_else(|| Error::invalid("invalid cache limit"))
        })
        .transpose()?;
    let registry = pull::registry_options(registry_http_loopback, &registry_ca)?;
    let lock = lock_state(&host.root)?;
    let root = StateRoot::new(fs::canonicalize(&host.root)?);
    let mode = host.mode;
    let seal_file = load_seal_file(seal_file.as_deref(), &root)?;
    check_state(&root)?;
    // Preserve the existing formatter upgrade fence before either DB migrates.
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
    let gateways = Gateways::start(&root, mode, &socket);
    let worker = open_worker(
        Host {
            root: root.clone(),
            ..host
        },
        &gateways,
        &socket,
        &store,
    )?;
    recovery::check_worker_history(&root)?;
    let cache = ArtifactCache::create(&root, cache_limit_bytes)?;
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
    cluster.resume(worker.inspect_node()?.id).await?;
    let (controller, receiver) = Channel::create();
    let commits = store.ledger_commits();
    cluster.attach_execution(controller.execution(Arc::clone(&commits)));
    let actor = controllers.into_actor(root.clone(), store, worker, keyring.clone(), &cluster);
    let actor = thread::spawn(move || actor.run(receiver));
    let uploads = Arc::new(Semaphore::new(to_usize(
        api::UPLOAD_CONCURRENCY,
        "upload concurrency",
    )?));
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
        },
        async move { shutdown.requested().await },
    )
    .await;
    cluster.shutdown().await;
    gateways.shutdown().await;
    drain(&uploads, &socket, actor).await?;
    drop(authority);
    drop(lock);
    result
}

struct Gateways {
    workspace: WorkspaceGateway,
    guest: GuestGateway,
}

impl Gateways {
    fn start(root: &StateRoot, mode: RuntimeMode, socket: &Path) -> Self {
        Self {
            workspace: WorkspaceGateway::start(
                root.to_owned(),
                mode,
                WorkspaceEndpoint::Local(socket.to_owned()),
            ),
            guest: GuestGateway::start(
                root.to_owned(),
                mode,
                GuestEndpoint::Local(socket.to_owned()),
            ),
        }
    }

    async fn shutdown(self) {
        self.workspace.shutdown().await;
        self.guest.shutdown().await;
    }
}

fn open_worker(
    host: Host,
    gateways: &Gateways,
    socket: &Path,
    store: &ControllerStore,
) -> Result<Worker> {
    let mut worker = Worker::open(WorkerConfig {
        workspace_gateway: Some(gateways.workspace.handle()),
        guest_gateway: Some(gateways.guest.handle()),
        private_gateway: Some(PrivateGateway {
            kind: GatewayKind::ControllerApi,
            socket: absolute(socket)?,
        }),
        private_networks: store.list_private_networks()?,
        ..WorkerConfig::new(host)
    })?;
    worker.bind_controller(store)?;
    worker.reserve_publications(store.publication_memory_mib()?);
    Ok(worker)
}

struct Controllers {
    images: preparation::Controller,
    management: management::Controller,
    publishers: Publishers,
    volumes: volume::Controller,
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
        let images = preparation::Controller::open(
            root,
            mode,
            drivers.clone(),
            guest_assets,
            builder_concurrency,
        )?;
        let management = management::Controller::open(
            root,
            mode,
            drivers.clone(),
            images.management_runtime(),
            Disposal::Release,
        )?;
        let publishers = Publishers::open(root, drivers.executable.clone())?;
        let volumes = volume::Controller::open(root, mode, drivers)?;
        let pulls = Puller::open(root, registry)?;
        let pruner = Pruner::open(root)?;
        Ok(Self {
            images,
            management,
            publishers,
            volumes,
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
        worker: Worker,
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
                worker,
                images: self.images,
                pulls: self.pulls,
                pruner: self.pruner,
                management: self.management,
                pool_claims: capsid_controller::PoolClaimWaiters::default(),
                failures: capsid_controller::Failures::default(),
                keyring,
            },
            publishers: self.publishers,
            volumes: self.volumes,
            workspaces,
            autoscale: autoscale::Controller::new(),
            sealing: Default::default(),
            leading: false,
            bundles_swept: Every::new(capsid_bundle::SWEEP_INTERVAL),
            reaped: Every::new(REAP_INTERVAL),
            purged: Every::new(PURGE_INTERVAL),
            durables: Every::new(DURABLE_INTERVAL),
            issuers: Default::default(),
        }
    }
}

fn check_state(root: &StateRoot) -> Result<()> {
    recovery::check(root)?;
    cluster::check_standalone(root)?;
    Ok(capsid_worker_journal::check_controller_binding(root)?)
}

fn absolute(socket: &Path) -> Result<PathBuf> {
    if socket.is_absolute() {
        return Ok(socket.to_owned());
    }
    Ok(env::current_dir()?.join(socket))
}

async fn drain(
    uploads: &Arc<Semaphore>,
    socket: &Path,
    actor: thread::JoinHandle<()>,
) -> Result<()> {
    // A cancelled handler can leave a blocking cache reservation or fallocate
    // task running. Keep the daemon lock until those tasks relinquish their
    // permits, so a replacement daemon cannot forget their future disk budget.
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
