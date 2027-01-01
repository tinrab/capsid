use std::{
    fs,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
};

use capsid_api as api;
use capsid_authority::Authority;
use capsid_cluster::{
    ControllerConnections, RaftPeers, Service, agent::HostWorker, finish_replacement,
};
use capsid_controller::{Admission, Channel, Core, Failures, PoolClaimWaiters};
use capsid_core::{ErrorReport as _, diagnostic, thread::JoinExt as _};
use capsid_dataset as dataset;
use capsid_edge::Listen;
use capsid_error::{Error, Result};
use capsid_host::{FileLock, ServiceTask, Shutdown, StateRoot, secret::SealingKey};
use capsid_preparation::{registry_options, requests::ImageRequests, sweep_image_work};
use capsid_recovery as recovery;
use capsid_store::ControllerStore;
use capsid_worker::{Host, HostBudget};
use capsid_worker_journal::WorkerJournal;
use capsid_workload::publishers::Publishers;
use capsid_workspace_host as workspace;
use tokio::{runtime, sync::Semaphore};
use tokio_util::sync::CancellationToken;

use crate::{
    actor::Actor,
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

    // Registries pulled over plain HTTP on loopback, and extra CA files.
    pub registry_http_loopback: Vec<String>,

    pub registry_ca: Vec<PathBuf>,

    pub api_listen: Option<SocketAddr>,

    pub ssh_listen: Option<SocketAddr>,

    pub beside: Beside,

    // The MCP tools the API serves over HTTP, which live in the binary.
    pub mcp: Arc<dyn api::Mcp>,
}

// What a daemon runs in its process beside the controller.
pub enum Beside {
    Nothing,

    // This host's worker, with its edge.
    Worker { edge: Option<Listen> },

    // Workers of the caller, which join the controller within the process. The
    // daemon ends once they do.
    Simulated(Simulation),
}

pub type Simulation = Box<dyn FnOnce(Arc<Service>, Authority) -> ServiceTask<Error> + Send>;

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
        registry_http_loopback,
        registry_ca,
        api_listen,
        ssh_listen,
        beside,
        mcp,
    } = config;
    let Runtime {
        host,
        dataset_storage,
    } = runtime.resolve(state_dir, matches!(beside, Beside::Worker { .. }))?;
    let registry = registry_options(registry_http_loopback, &registry_ca)?;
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
    let budget = HostBudget::open(&root, host.memory)?;
    let admission = Admission::new(root.clone(), budget.clone(), host.network.dns_upstream);
    sweep_image_work(&root, drivers.systemd.as_ref())?;
    dataset::limit(&root, dataset_storage)?;
    let images = ImageRequests::create(&root, registry, drivers.guest_assets)?;
    let publishers = Publishers::open(&root, mode, drivers.executable)?;
    let listener = api::bind(&socket).await?;
    let mut shutdown = Shutdown::listen()?;
    cluster.start(node).await?;
    let (controller, receiver) = Channel::create();
    let commits = store.commits();
    cluster.attach_execution(controller.execution(Arc::clone(&commits)));
    let core = Core {
        root: root.clone(),
        store,
        admission,
        images,
        pool_claims: PoolClaimWaiters::default(),
        failures: Failures::default(),
        keyring: keyring.clone(),
        challenges: Default::default(),
    };
    let workspaces =
        workspace::Controller::new(runtime::Handle::current(), Arc::clone(&cluster.attachments));
    let actor = Actor::new(core, publishers, workspaces);
    let actor = thread::spawn(move || actor.run(receiver));
    let uploads = Arc::new(Semaphore::new(to_usize(
        api::UPLOAD_CONCURRENCY,
        "upload concurrency",
    )?));
    let host = Host {
        root: root.clone(),
        ..host
    };
    let worker = match beside {
        Beside::Nothing => None,
        Beside::Worker { edge } => HostWorker::open(host, edge, budget)
            .await?
            .map(HostWorker::start),
        Beside::Simulated(start) => Some(start(Arc::clone(&cluster), authority.clone())),
    };
    let failed = worker
        .as_ref()
        .map_or_else(CancellationToken::new, ServiceTask::finished);
    let serving = authority.clone();
    let result = api::serve(
        listener,
        api::Config {
            root,
            mode,
            cluster: Arc::clone(&cluster),
            controller,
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
                () = serving.replaced() => {}
                () = serving.poisoned() => {
                    diagnostic::error!(
                        "a write of this controller went without an answer; \
                         the daemon exits so that a restart applies the committed log again"
                    );
                }
            }
            serving.stop();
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
    // Whatever else failed while stopping, failed because the group is gone.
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
