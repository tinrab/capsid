pub(crate) mod admission;
mod intent;
mod launch;
mod reconcile;
mod record;
mod retention;
mod runtime;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env::{
        self,
        consts::{ARCH, OS},
    },
    fs,
    path::{Path, PathBuf},
    process::Child,
    sync::Arc,
    thread,
    time::Instant,
};

use admission::{Reservations, SUPERVISOR_MEMORY_MIB, UploadBudget};
use cell_model::{
    AttemptId, Category, Instance, InstanceId, Isolation, NetworkId, PendingReason,
    Runtime as InstanceRuntime, RuntimeMode, private_network::Network,
    time::BootId,
};
use cell_protocol::ErrorReport;
pub use intent::IntentStore;
pub use record::{CleanupState, WorkerRecord};
pub(crate) use retention::{COLLECTION_BATCH, HISTORY_CAPACITY, admit_metadata};
pub(crate) use runtime::{Authority, ManagementHandle, Runtime};

use crate::{
    cluster, diagnostic,
    error::{Error, Result, retained_category},
    host::{self, StateLayout},
    netns::{self, Budget, NetworkOptions, protection},
    node::{Capability, Capacity, Report, Scheduling},
    private_network::GatewayKind,
    runtime::{Docker, Firecracker, RuntimeConfig, docker::Engine},
    secrets::{HostKey, LaunchEnvironment},
    store::{ControllerStore, WorkerJournal},
};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DriverPaths {
    pub cell: PathBuf,

    pub firecracker: Option<Firecracker>,

    pub docker: Option<Docker>,
}

impl DriverPaths {
    // A Docker-only host may lack Firecracker; any other host needs it.
    pub fn discover(bundled: Option<&Path>, docker: Option<Docker>) -> Result<Self> {
        let firecracker = match Firecracker::locate(bundled) {
            Ok(tools) => Some(tools),
            Err(error) if docker.is_none() => return Err(error),
            Err(_) => None,
        };
        Ok(Self {
            cell: env::current_exe()?,
            firecracker,
            docker,
        })
    }

    pub(crate) fn runtime(&self, runtime: InstanceRuntime) -> Result<RuntimeConfig> {
        match runtime {
            InstanceRuntime::Firecracker => self
                .firecracker
                .clone()
                .map(RuntimeConfig::Firecracker)
                .ok_or_else(|| {
                    Error::unsupported("this worker is not configured for the firecracker runtime")
                }),
            InstanceRuntime::Docker => self.docker().cloned().map(RuntimeConfig::Docker),
        }
    }

    pub(crate) fn engine(&self) -> Result<Engine> {
        Engine::connect(&self.docker()?.socket)
    }

    pub(crate) fn docker(&self) -> Result<&Docker> {
        self.docker.as_ref().ok_or_else(|| {
            Error::unsupported("this worker is not configured for the docker runtime")
        })
    }

    pub(crate) fn minimum_isolation(&self) -> Isolation {
        self.docker
            .as_ref()
            .map_or(Isolation::Standard, |docker| docker.minimum_isolation)
    }

    pub(crate) fn gpus(&self) -> &[String] {
        self.docker
            .as_ref()
            .map_or(&[][..], |docker| docker.gpus.as_slice())
    }

    pub(crate) fn gvisor(&self) -> bool {
        self.docker
            .as_ref()
            .is_some_and(|docker| docker.gvisor.is_some())
    }

    pub(crate) fn runtimes(&self) -> BTreeSet<InstanceRuntime> {
        let mut runtimes = BTreeSet::new();
        if self.firecracker.is_some() {
            runtimes.insert(InstanceRuntime::Firecracker);
        }

        if self.docker.is_some() {
            runtimes.insert(InstanceRuntime::Docker);
        }
        runtimes
    }
}

pub(crate) struct PrivateGateway {
    pub kind: GatewayKind,

    pub socket: PathBuf,
}

pub(crate) struct WorkerConfig {
    pub root: PathBuf,

    pub mode: RuntimeMode,

    pub paths: DriverPaths,

    pub network: NetworkOptions,

    pub workspace_gateway: Option<crate::workspace::gateway::Handle>,

    pub guest_gateway: Option<crate::guest::gateway::Handle>,

    pub private_gateway: Option<PrivateGateway>,

    pub private_networks: Vec<Network>,

    pub secret_key: Option<Arc<HostKey>>,
}

impl WorkerConfig {
    pub(crate) fn new(root: PathBuf, mode: RuntimeMode, paths: DriverPaths) -> Self {
        Self {
            root,
            mode,
            paths,
            network: NetworkOptions::default(),
            workspace_gateway: None,
            guest_gateway: None,
            private_gateway: None,
            private_networks: Vec::new(),
            secret_key: None,
        }
    }
}

pub struct Worker {
    workspace_gateway: Option<crate::workspace::gateway::Handle>,
    guest_gateway: Option<crate::guest::gateway::Handle>,
    private_gateway_kind: GatewayKind,
    private_api: Option<PathBuf>,
    private_catalog: BTreeMap<NetworkId, Network>,
    // An enrolled worker reaches its controller's network authority through its runtime.
    egress_authority: bool,
    secret_key: Option<Arc<HostKey>>,
    root: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    docker: Option<Engine>,
    journal: WorkerJournal,
    boot: BootId,
    children: Vec<Child>,
    bootstrap_retries: HashMap<AttemptId, Instant>,
    containers_collected: Option<Instant>,
    history_cursor: Option<InstanceId>,
    reserved_auxiliary: Option<Reservations>,
    reserved_volumes: Option<Reservations>,
    reserved_publication_memory_mib: u64,
    peer_network: Option<cell_p2p::MemoryReservation>,
    network: NetworkOptions,
    uploads: UploadBudget,
    reserved_acquisitions: Reservations,
}

impl Worker {
    pub(crate) fn update_private_networks(&mut self, networks: Vec<Network>) {
        self.private_catalog = networks.into_iter().map(|n| (n.id, n)).collect();
    }

    fn engine(&self) -> Result<&Engine> {
        self.docker.as_ref().ok_or_else(|| {
            Error::unsupported("this worker is not configured for the docker runtime")
        })
    }

    fn capabilities(&self) -> BTreeSet<Capability> {
        let mut capabilities = BTreeSet::from([
            Capability::Execution,
            Capability::Attachments,
            Capability::RemoteCopy,
            Capability::Management,
            Capability::WorkspaceStorage,
        ]);
        if self.workspace_gateway.is_some() {
            capabilities.insert(Capability::WorkspaceData);
        }

        if self.private_api.is_some() && netns::preflight_private().is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }

        if self.mode == RuntimeMode::DiagnosticUnjailed {
            capabilities.insert(Capability::SecretEnvironment);
        }

        if self.egress_authority && netns::preflight().is_ok() {
            capabilities.insert(Capability::RestrictedEgress);
        }

        if self.paths.gvisor() {
            capabilities.insert(Capability::Gvisor);
        }

        if self
            .paths
            .docker
            .as_ref()
            .is_some_and(|docker| docker.gvisor_gpu.is_some())
        {
            capabilities.insert(Capability::GvisorGpus);
        }
        capabilities
    }

    pub(crate) fn inspect_node(&self) -> Result<Report> {
        let memory = admission::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(Report {
            peer_network: self.peer_network,
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(Scheduling {
                labels: Default::default(),
                public_egress: netns::preflight().is_ok(),
                overhead_mib: SUPERVISOR_MEMORY_MIB,
                public_egress_mib: Budget::load()?.memory_mib(),
            }),
            execution_error: None,
            id: self.journal.node_id()?,
            boot_id: self.boot.clone(),
            architecture: ARCH.to_owned(),
            operating_system: OS.to_owned(),
            runtimes: self.paths.runtimes(),
            diagnostic_unjailed: self.mode == RuntimeMode::DiagnosticUnjailed,
            minimum_isolation: self.paths.minimum_isolation(),
            capacity: Capacity {
                logical_cpus: thread::available_parallelism()?.get(),
                memory_total_mib: memory.total_mib,
                memory_available_mib: memory.available_mib,
                storage_total_bytes: filesystem.f_blocks.saturating_mul(filesystem.f_frsize),
                storage_available_bytes: filesystem.f_bavail.saturating_mul(filesystem.f_frsize),
                gpus: self.paths.gpus().len(),
            },
        })
    }

    pub(crate) fn bind_controller(&mut self, store: &ControllerStore) -> Result<()> {
        Ok(self.journal.bind_authority(&store.authority_epoch()?)?)
    }

    pub(crate) fn open(config: WorkerConfig) -> Result<Self> {
        let WorkerConfig {
            root,
            mode,
            mut paths,
            network,
            workspace_gateway,
            guest_gateway,
            private_gateway,
            private_networks,
            secret_key,
        } = config;
        network.validate()?;
        if mode == RuntimeMode::Jailed && !rustix::process::geteuid().is_root() {
            return Err(Error::internal(
                "jailed worker requires privileged host setup; no automatic fallback to unjailed execution",
            ));
        }

        host::private_directory(&root)?;
        let root = fs::canonicalize(root)?;
        let engine = paths
            .docker
            .as_ref()
            .map(|docker| {
                Engine::connect(&docker.socket)
                    .and_then(|engine| engine.ping().map(|()| engine))
                    .map_err(|error| {
                        Error::internal(format!(
                            "docker engine at {} is unreachable",
                            docker.socket.display()
                        ))
                        .with_source(error)
                    })
            })
            .transpose()?;

        for name in [
            "artifacts",
            "imports",
            "images",
            "attempts",
            "instances",
            "jails",
        ] {
            host::private_directory(&root.join(name))?;
        }

        if let (Some(docker), Some(engine)) = (&mut paths.docker, &engine) {
            docker.gpus = engine.gpus().unwrap_or_else(|error| {
                diagnostic::warning!("docker GPUs are unavailable: {}", error.report());
                Vec::new()
            });
            let probes = root.join("gvisor-probe");
            if let Some(runtime) = docker.gvisor.clone()
                && let Err(error) = engine.probe(&probes, docker, &runtime, None)
            {
                diagnostic::warning!(
                    "gvisor runtime {runtime} is unavailable: {}",
                    error.report()
                );
                docker.gvisor = None;
            }
            if let Some(runtime) = docker.gvisor_gpu.clone() {
                let probed = match docker.gpus.first() {
                    Some(gpu) => engine.probe(&probes, docker, &runtime, Some(gpu)),
                    None => Err(Error::unsupported("docker has no GPUs")),
                };
                if let Err(error) = probed {
                    diagnostic::warning!(
                        "gvisor GPU runtime {runtime} is unavailable: {}",
                        error.report()
                    );
                    docker.gvisor_gpu = None;
                }
            }
        }

        let journal = WorkerJournal::open(&root.worker_db())?;
        let peer_network = cluster::peer_memory_reservation(&root)?;
        protection::publish(
            &root,
            network.protected_addresses.iter().copied(),
            Some(network.dns_upstream),
        )?;
        let mut worker = Self {
            private_gateway_kind: private_gateway
                .as_ref()
                .map_or(GatewayKind::default(), |gateway| gateway.kind),
            private_api: private_gateway.map(|gateway| gateway.socket),
            workspace_gateway,
            guest_gateway,
            private_catalog: Default::default(),
            egress_authority: false,
            secret_key,
            root,
            mode,
            paths,
            docker: engine,
            journal,
            boot: host::boot_id()?,
            children: Vec::new(),
            bootstrap_retries: HashMap::new(),
            containers_collected: None,
            history_cursor: None,
            reserved_auxiliary: Some(Reservations::default()),
            reserved_volumes: Some(Reservations::default()),
            reserved_publication_memory_mib: 0,
            peer_network: None,
            network,
            uploads: UploadBudget::default(),
            reserved_acquisitions: Reservations::default(),
        };
        worker.update_private_networks(private_networks);
        worker.reserve_peer_network(peer_network)?;
        Ok(worker)
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        store: &impl IntentStore,
    ) -> Result<Option<LaunchEnvironment>> {
        store
            .launch_environment(instance, self.secret_key.as_deref())
            .map_err(|error| {
                if error.category() == Category::Busy
                    && !retained_category(&error)
                        .is_some_and(Category::is_terminal_startup_rejection)
                {
                    PendingReason::SecretDeliveryUnavailable.into()
                } else {
                    error
                }
            })
    }

    pub(crate) fn enable_egress_authority(&mut self) {
        self.egress_authority = true;
    }
}

#[cfg(test)]
mod tests;
