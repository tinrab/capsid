mod admission;
mod intent;
mod launch;
mod reconcile;
mod record;
mod retention;
mod runtime;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env::consts::{ARCH, OS},
    fs,
    path::PathBuf,
    process::Child,
    sync::Arc,
    thread,
    time::Instant,
};

pub use intent::IntentStore;
pub use record::{CleanupState, WorkerRecord};
pub(crate) use runtime::{Authority, ManagementHandle, Runtime};

use crate::{
    admission::{Reservations, SUPERVISOR_MEMORY_MIB, UploadBudget},
    cluster,
    domain::{
        AttemptId, Instance, InstanceId, Isolation, NetworkId, PendingReason,
        Runtime as InstanceRuntime,
    },
    error::{Category, Error, Result},
    host::{self, StateLayout},
    netns::{self, Budget, NetworkOptions, protection},
    node::{Capability, Capacity, Inspection, Scheduling},
    private_network::{GatewayKind, Network},
    runtime::{Docker, Firecracker, RuntimeConfig, docker::Engine},
    secrets::{HostKey, LaunchEnvironment},
    store::{ControllerStore, WorkerJournal},
    supervisor::RuntimeMode,
};

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DriverPaths {
    pub cell: PathBuf,

    pub firecracker: Option<Firecracker>,

    pub docker: Option<Docker>,
}

impl DriverPaths {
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
    boot: String,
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
    pub(crate) fn configure_workspace_gateway(
        &mut self,
        gateway: crate::workspace::gateway::Handle,
    ) {
        self.workspace_gateway = Some(gateway);
    }

    pub(crate) fn configure_guest_gateway(&mut self, gateway: crate::guest::gateway::Handle) {
        self.guest_gateway = Some(gateway);
    }

    pub(crate) fn configure_private_networks(&mut self, networks: Vec<Network>) {
        self.private_catalog = networks.into_iter().map(|n| (n.id, n)).collect();
    }

    pub(crate) fn configure_private_api(&mut self, socket: PathBuf) {
        self.private_api = Some(socket);
    }

    pub(crate) fn configure_private_relay(&mut self, socket: PathBuf) {
        self.private_api = Some(socket);
        self.private_gateway_kind = GatewayKind::WorkerRelay;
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

    pub(crate) fn inspect_node(&self) -> Result<Inspection> {
        let memory = crate::admission::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(Inspection {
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

    pub fn open(root: PathBuf, mode: RuntimeMode, mut paths: DriverPaths) -> Result<Self> {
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
                eprintln!("docker GPUs are unavailable: {error}");
                Vec::new()
            });
            let probes = root.join("gvisor-probe");
            if let Some(runtime) = docker.gvisor.clone()
                && let Err(error) = engine.probe(&probes, docker, &runtime, None)
            {
                eprintln!("gvisor runtime {runtime} is unavailable: {error}");
                docker.gvisor = None;
            }
            if let Some(runtime) = docker.gvisor_gpu.clone() {
                let probed = match docker.gpus.first() {
                    Some(gpu) => engine.probe(&probes, docker, &runtime, Some(gpu)),
                    None => Err(Error::unsupported("docker has no GPUs")),
                };
                if let Err(error) = probed {
                    eprintln!("gvisor GPU runtime {runtime} is unavailable: {error}");
                    docker.gvisor_gpu = None;
                }
            }
        }

        let journal = WorkerJournal::open(&root.worker_db())?;
        let peer_network = cluster::peer_memory_reservation(&root)?;
        let mut worker = Self {
            private_api: None,
            workspace_gateway: None,
            guest_gateway: None,
            private_gateway_kind: Default::default(),
            private_catalog: Default::default(),
            egress_authority: false,
            secret_key: None,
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
            network: Default::default(),
            uploads: UploadBudget::default(),
            reserved_acquisitions: Reservations::default(),
        };
        worker.reserve_peer_network(peer_network)?;
        Ok(worker)
    }

    pub(crate) fn configure_secret_key(&mut self, key: Option<Arc<HostKey>>) {
        self.secret_key = key;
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
                    && !Category::retained(&error)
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

    pub fn configure_network(&mut self, options: NetworkOptions) -> Result<()> {
        options.validate()?;
        protection::publish(
            &self.root,
            options.protected_addresses.iter().copied(),
            Some(options.dns_upstream),
        )?;
        self.network = options;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
