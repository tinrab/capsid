//! Local admission, owned resources, and recovery of independent VM supervisors.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env::consts::{ARCH, OS},
    fs, io,
    path::PathBuf,
    process::Child,
    sync::Arc,
    thread,
    time::Instant,
};

use crate::{
    admission::{Reservations, UploadBudget},
    cluster,
    domain::{
        AttemptId, Instance, InstanceId, Isolation, NetworkId, PendingReason,
        Runtime as InstanceRuntime, SUPERVISOR_MEMORY_MIB,
    },
    egress::{self, Budget, NetworkOptions, protection},
    error::Category,
    host,
    node::{Capability, Capacity, Inspection, Scheduling},
    private_network::{GatewayKind, Network},
    runtime::{Docker, Firecracker, RuntimeConfig, docker},
    secrets::{HostKey, LaunchEnvironment},
    store::{ControllerStore, WorkerJournal},
    supervisor::{self, RuntimeMode},
};

mod admission;
mod intent;
mod launch;
mod reconcile;
mod retention;
mod runtime;
pub use intent::IntentStore;
pub(crate) use runtime::ManagementHandle;
pub(crate) use runtime::{Authority, Runtime};

/// Host-selected binaries. Requests never select a privileged executable.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DriverPaths {
    /// Installed Cell executable, also used for independent supervisors.
    pub cell: PathBuf,
    /// Firecracker and its matching jailer, when this worker runs microVMs.
    pub firecracker: Option<Firecracker>,
    /// Docker, when this worker runs containers.
    pub docker: Option<Docker>,
}

impl DriverPaths {
    /// Host settings for the runtime that executes `runtime`.
    pub(crate) fn runtime(&self, runtime: InstanceRuntime) -> io::Result<RuntimeConfig> {
        match runtime {
            InstanceRuntime::Firecracker => self
                .firecracker
                .clone()
                .map(RuntimeConfig::Firecracker)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::Unsupported,
                        "this worker is not configured for the firecracker runtime",
                    )
                }),
            InstanceRuntime::Docker => {
                self.docker
                    .clone()
                    .map(RuntimeConfig::Docker)
                    .ok_or_else(|| {
                        io::Error::new(
                            io::ErrorKind::Unsupported,
                            "this worker is not configured for the docker runtime",
                        )
                    })
            }
        }
    }

    /// Docker settings, for operations on existing containers.
    pub(crate) fn docker(&self) -> io::Result<&Docker> {
        self.docker.as_ref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::Unsupported,
                "this worker is not configured for the docker runtime",
            )
        })
    }

    /// The weakest isolation this worker accepts for Docker instances.
    pub(crate) fn minimum_isolation(&self) -> Isolation {
        self.docker
            .as_ref()
            .map_or(Isolation::Standard, |docker| docker.minimum_isolation)
    }

    /// GPUs Docker can attach to containers here, as CDI device names.
    pub(crate) fn gpus(&self) -> &[String] {
        self.docker
            .as_ref()
            .map_or(&[][..], |docker| docker.gpus.as_slice())
    }

    /// Whether Docker instances can run under gVisor here.
    pub(crate) fn gvisor(&self) -> bool {
        self.docker
            .as_ref()
            .is_some_and(|docker| docker.gvisor.is_some())
    }

    /// The runtimes this worker can execute.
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

/// One local worker with an independent durable execution journal.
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
        if self.private_api.is_some() && egress::preflight_private().is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }
        if self.mode == RuntimeMode::DiagnosticUnjailed {
            capabilities.insert(Capability::SecretEnvironment);
        }
        if self.egress_authority && egress::preflight().is_ok() {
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

    /// Inspect this worker without launching or changing any workload.
    pub(crate) fn inspect_node(&self) -> io::Result<Inspection> {
        let (memory_total_mib, memory_available_mib) = crate::admission::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(Inspection {
            peer_network: self.peer_network,
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(Scheduling {
                labels: Default::default(),
                public_egress: egress::preflight().is_ok(),
                overhead_mib: SUPERVISOR_MEMORY_MIB,
                public_egress_mib: Budget::load()?.memory_mib(),
            }),
            execution_error: None,
            id: self.journal.node_id().map_err(io::Error::other)?,
            boot_id: self.boot.clone(),
            architecture: ARCH.to_owned(),
            operating_system: OS.to_owned(),
            runtimes: self.paths.runtimes(),
            diagnostic_unjailed: self.mode == RuntimeMode::DiagnosticUnjailed,
            minimum_isolation: self.paths.minimum_isolation(),
            capacity: Capacity {
                logical_cpus: thread::available_parallelism()?.get(),
                memory_total_mib,
                memory_available_mib,
                storage_total_bytes: filesystem.f_blocks.saturating_mul(filesystem.f_frsize),
                storage_available_bytes: filesystem.f_bavail.saturating_mul(filesystem.f_frsize),
                gpus: self.paths.gpus().len(),
            },
        })
    }
    /// Retain controller ownership independently before accepting node work.
    pub(crate) fn bind_controller(&mut self, store: &ControllerStore) -> io::Result<()> {
        self.journal
            .bind_authority(&store.authority_epoch().map_err(io::Error::other)?)
            .map_err(io::Error::other)
    }
    /// Initialize owned directories. Requires an explicitly selected diagnostic mode without root.
    pub fn open(root: PathBuf, mode: RuntimeMode, mut paths: DriverPaths) -> io::Result<Self> {
        if mode == RuntimeMode::Jailed && !rustix::process::geteuid().is_root() {
            return Err(io::Error::other(
                "jailed worker requires privileged host setup; no automatic fallback to unjailed execution",
            ));
        }
        supervisor::private_directory(&root)?;
        let root = fs::canonicalize(root)?;
        if let Some(docker) = &paths.docker {
            docker::ping(&docker.socket).map_err(|error| {
                io::Error::other(format!(
                    "docker engine at {} is unreachable: {error}",
                    docker.socket.display()
                ))
            })?;
        }
        for name in [
            "artifacts",
            "imports",
            "images",
            "attempts",
            "instances",
            "jails",
        ] {
            supervisor::private_directory(&root.join(name))?;
        }
        if let Some(docker) = &mut paths.docker {
            docker.gpus = docker::gpus(&docker.socket).unwrap_or_else(|error| {
                eprintln!("docker GPUs are unavailable: {error}");
                Vec::new()
            });
            let probes = root.join("gvisor-probe");
            if let Some(runtime) = docker.gvisor.clone()
                && let Err(error) = docker::probe(&probes, docker, &runtime, None)
            {
                eprintln!("gvisor runtime {runtime} is unavailable: {error}");
                docker.gvisor = None;
            }
            if let Some(runtime) = docker.gvisor_gpu.clone() {
                let probed = match docker.gpus.first() {
                    Some(gpu) => docker::probe(&probes, docker, &runtime, Some(gpu)),
                    None => Err(io::Error::other("docker has no GPUs")),
                };
                if let Err(error) = probed {
                    eprintln!("gvisor GPU runtime {runtime} is unavailable: {error}");
                    docker.gvisor_gpu = None;
                }
            }
        }
        let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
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

    /// Configure a host-selected key without placing it in any retained configuration.
    pub(crate) fn configure_secret_key(&mut self, key: Option<Arc<HostKey>>) {
        self.secret_key = key;
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        store: &impl IntentStore,
    ) -> io::Result<Option<LaunchEnvironment>> {
        store
            .launch_environment(instance, self.secret_key.as_deref())
            .map_err(|error| {
                if error.kind() == io::ErrorKind::WouldBlock
                    && !Category::retained(&error)
                        .is_some_and(Category::is_terminal_startup_rejection)
                {
                    PendingReason::SecretDeliveryUnavailable.into_io()
                } else {
                    error
                }
            })
    }

    /// Account for an enrolled runtime's network authority adapter.
    pub(crate) fn enable_egress_authority(&mut self) {
        self.egress_authority = true;
    }

    /// Set node-selected resolver and protected destinations before serving requests.
    pub fn configure_network(&mut self, options: NetworkOptions) -> io::Result<()> {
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
