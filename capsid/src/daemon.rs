use std::{
    env,
    fs::{self, File},
    future,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use capsid_host::{StateLayout, secret::HostKey};
use capsid_model::RuntimeMode;
use capsid_registry::RegistryOptions;
use capsid_store::{Authority, ControllerStore};
use capsid_vmm::Drivers;
use tokio::{signal::unix::SignalKind, sync::Semaphore};

use crate::{api, cluster::{self, Service, controllers::{ControllerConnections, RaftPeers}}, actor::Actor, guest};
use capsid_workload::{self as workload, pool};
use capsid_workspace_host as workspace;
use capsid_recovery as recovery;
use capsid_controller::{Channel, Core};
use capsid_worker::{management::{self, Disposal}, PrivateGateway, Worker, WorkerConfig};
use capsid_preparation::{self as preparation, BuilderConcurrency, pruning, pull};
use capsid_template as template;
use capsid_volume as volume;
use capsid_artifact::ArtifactCache;
use capsid_attempt::{network::NetworkOptions, private_network::GatewayKind};
use capsid_error::{Error, Result};

// What every host process, controller daemon or enrolled worker, starts from.
pub struct Host {
    pub root: PathBuf,

    pub mode: RuntimeMode,

    pub drivers: Drivers,

    pub network: NetworkOptions,
}

pub struct Config {
    pub host: Host,

    pub socket: PathBuf,

    pub secret_key_file: Option<PathBuf>,

    pub guest_assets: Option<PathBuf>,

    pub cache_limit_bytes: Option<u64>,

    pub builder_concurrency: BuilderConcurrency,

    pub registry: RegistryOptions,

    pub api_listen: Option<SocketAddr>,
}

pub async fn serve(config: Config) -> Result<()> {
    let Config {
        host,
        socket,
        secret_key_file,
        guest_assets,
        cache_limit_bytes,
        builder_concurrency,
        registry,
        api_listen,
    } = config;
    let lock = lock_state(&host.root)?;
    let root = fs::canonicalize(&host.root)?;
    let mode = host.mode;
    let secret_key = load_secret_key(secret_key_file.as_deref(), &root)?;
    let secret_key_configured = secret_key.is_some();
    check_state(&root)?;
    // Preserve the existing formatter upgrade fence before either DB migrates.
    let authority = Authority::start(
        &root.controller_db(),
        RaftPeers(Arc::new(ControllerConnections::new(&root))),
    )?;
    let store = ControllerStore::open(&authority)?;
    let leadership = authority.leadership();
    let key_checked = match &secret_key {
        Some(key) => store.check_secret_key(key)?,
        None => true,
    };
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
        secret_key.clone(),
    )?;
    let cluster = Arc::new(Service::new(root.clone(), authority.clone()));
    recovery::check_worker_history(&root)?;
    let cache = ArtifactCache::configure(&root, cache_limit_bytes)?;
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
    cluster.resume(worker.inspect_node()?.id).await?;
    let (controller, receiver) = Channel::create();
    let commits = store.ledger_commits();
    cluster.attach_execution(controller.execution(Arc::clone(&commits)));
    let actor = controllers.into_actor(
        root.clone(),
        store,
        worker,
        secret_key,
        &cluster,
        key_checked,
    );
    let actor = thread::spawn(move || actor.run(receiver));
    let uploads = Arc::new(Semaphore::new(api::UPLOAD_CONCURRENCY as usize));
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
            secret_key_configured,
            leadership,
            api_listen,
        },
        shutdown_signal(),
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
    workspace: workspace::gateway::Service,
    guest: guest::gateway::Service,
}

impl Gateways {
    fn start(root: &Path, mode: RuntimeMode, socket: &Path) -> Self {
        Self {
            workspace: workspace::gateway::Service::start(
                root.to_owned(),
                mode,
                workspace::gateway::Endpoint::Local(socket.to_owned()),
            ),
            guest: guest::gateway::Service::start(
                root.to_owned(),
                mode,
                guest::gateway::Endpoint::Local(socket.to_owned()),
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
    secret_key: Option<Arc<HostKey>>,
) -> Result<Worker> {
    let mut worker = Worker::open(WorkerConfig {
        network: host.network,
        workspace_gateway: Some(gateways.workspace.handle()),
        guest_gateway: Some(gateways.guest.handle()),
        private_gateway: Some(PrivateGateway {
            kind: GatewayKind::ControllerApi,
            socket: absolute(socket)?,
        }),
        private_networks: store.list_private_networks()?,
        secret_key,
        ..WorkerConfig::new(host.root, host.mode, host.drivers)
    })?;
    worker.bind_controller(store)?;
    worker.admission_mut().publication_memory_mib = store.publication_memory_mib()?;
    Ok(worker)
}

struct Controllers {
    images: preparation::Controller,
    management: management::Controller,
    publishers: workload::Publishers,
    volumes: volume::Controller,
    pulls: pull::Controller,
    pruner: pruning::Controller,
}

impl Controllers {
    fn open(
        root: &Path,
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
        let publishers = workload::Publishers::open(root, drivers.executable.clone())?;
        let volumes = volume::Controller::open(root, mode, drivers)?;
        let pulls = pull::Controller::open(root, registry)?;
        let pruner = pruning::Controller::open(root)?;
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
        root: PathBuf,
        store: ControllerStore,
        worker: Worker,
        secret_key: Option<Arc<HostKey>>,
        cluster: &Service,
        key_checked: bool,
    ) -> Actor {
        let workspaces = workspace::Controller::new(
            tokio::runtime::Handle::current(),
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
                pool_claims: capsid_controller::Pending::default(),
                secret_key,
            },
            publishers: self.publishers,
            volumes: self.volumes,
            workspaces,
            autoscale: workload::autoscale::Controller::new(),
            templates: capsid_relocation::template::Controller::new(),
            key_checked,
            leading: false,
        }
    }
}

fn check_state(root: &Path) -> Result<()> {
    recovery::check(root)?;
    cluster::check_standalone(root)?;
    Ok(capsid_store::check_controller_binding(root)?)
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
    actor
        .join()
        .map_err(|_| Error::internal("control worker panicked"))
}

fn lock_state(root: &Path) -> Result<File> {
    capsid_host::private_directory(root)?;
    capsid_host::try_lock_file(&root.join("daemon.lock"))?
        .ok_or_else(|| Error::busy("another daemon owns this state directory"))
}

fn load_secret_key(path: Option<&Path>, root: &Path) -> Result<Option<Arc<HostKey>>> {
    let Some(path) = path else {
        return Ok(None);
    };
    if fs::canonicalize(path)?.starts_with(root) {
        return Err(Error::invalid(
            "managed secret key must be outside the node state directory",
        ));
    }
    Ok(Some(Arc::new(HostKey::load(path)?)))
}

async fn shutdown_signal() {
    let mut terminate = tokio::signal::unix::signal(SignalKind::terminate()).ok();
    let terminated = async {
        match &mut terminate {
            Some(signal) => {
                signal.recv().await;
            }
            None => future::pending::<()>().await,
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        () = terminated => {}
    }
}
