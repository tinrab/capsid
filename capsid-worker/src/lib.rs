mod admission;
mod feed;
mod intent;
mod launch;
pub mod management;
mod reconcile;
mod retention;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    env::consts::{ARCH, OS},
    fs,
    path::{Path, PathBuf},
    process::Child,
    sync::{Arc, OnceLock},
    thread,
    time::Instant,
};

use capsid_attempt::{network::NetworkOptions, private_network::GatewayKind};
use capsid_checkpoint as checkpoint;
use capsid_error::{Error, Result, retained_category};
use capsid_host::{
    StateLayout, diagnostic,
    secret::{HostKey, LaunchEnvironment},
};
use capsid_model::{
    AttemptId, Category, Instance, InstanceId, NetworkId, PendingReason, Runtime, RuntimeMode,
    checkpoint::Compatibility, private_network::Network, time::BootId,
};
use capsid_network::{self as network, Budget, protection};
use capsid_placement::{
    node::{Capability, Capacity, Report, Scheduling},
    reservation::SUPERVISOR_MEMORY_MIB,
};
use capsid_protocol::ErrorReport;
use capsid_runtime::{DockerDriver, Drivers};
use capsid_store::ControllerStore;
use capsid_worker_journal::WorkerJournal;

use crate::admission::Admission;
pub use crate::{
    admission::{UploadAllocation, reserved_memory_mib},
    feed::InstanceFeed,
    intent::IntentStore,
    retention::admit_metadata,
};

// Keeps only the Docker features this host's engine can run.
fn probe_docker(probes: &Path, docker: &mut DockerDriver) {
    let DockerDriver { settings, engine } = docker;
    settings.gpus = engine.gpus().unwrap_or_else(|error| {
        diagnostic::warning!("docker GPUs are unavailable: {}", error.report());
        Vec::new()
    });
    if let Some(runtime) = settings.gvisor.clone()
        && let Err(error) = engine.probe(probes, settings, &runtime, None)
    {
        diagnostic::warning!(
            "gvisor runtime {runtime} is unavailable: {}",
            error.report()
        );
        settings.gvisor = None;
    }

    if let Some(runtime) = settings.gvisor_gpu.clone() {
        let probed = match settings.gpus.first() {
            Some(gpu) => engine.probe(probes, settings, &runtime, Some(gpu)),
            None => Err(capsid_runtime::Error::unsupported("docker has no GPUs")),
        };
        if let Err(error) = probed {
            diagnostic::warning!(
                "gvisor GPU runtime {runtime} is unavailable: {}",
                error.report()
            );
            settings.gvisor_gpu = None;
        }
    }
}

pub struct PrivateGateway {
    pub kind: GatewayKind,

    pub socket: PathBuf,
}

// Where a node keeps its state and how it runs instances.
pub struct Host {
    pub root: PathBuf,

    pub mode: RuntimeMode,

    pub drivers: Drivers,

    pub network: NetworkOptions,
}

impl Host {
    pub fn new(root: PathBuf, mode: RuntimeMode, drivers: Drivers) -> Self {
        Self {
            root,
            mode,
            drivers,
            network: NetworkOptions::default(),
        }
    }
}

pub struct WorkerConfig {
    pub host: Host,

    pub workspace_gateway: Option<InstanceFeed>,

    pub guest_gateway: Option<InstanceFeed>,

    pub private_gateway: Option<PrivateGateway>,

    pub private_networks: Vec<Network>,

    pub secret_key: Option<Arc<HostKey>>,
}

impl WorkerConfig {
    pub fn new(host: Host) -> Self {
        Self {
            host,
            workspace_gateway: None,
            guest_gateway: None,
            private_gateway: None,
            private_networks: Vec::new(),
            secret_key: None,
        }
    }
}

pub struct Worker {
    workspace_gateway: Option<InstanceFeed>,
    guest_gateway: Option<InstanceFeed>,
    private_gateway_kind: GatewayKind,
    private_api: Option<PathBuf>,
    private_catalog: BTreeMap<NetworkId, Network>,
    // An enrolled worker reaches its controller's network authority through its runtime.
    egress_authority: bool,
    secret_key: Option<Arc<HostKey>>,
    pub root: PathBuf,
    pub mode: RuntimeMode,
    pub drivers: Drivers,
    journal: WorkerJournal,
    boot: BootId,
    children: Vec<Child>,
    bootstrap_retries: HashMap<AttemptId, Instant>,
    containers_collected: Option<Instant>,
    history_cursor: Option<InstanceId>,
    admission: Admission,
    network: NetworkOptions,
    // Hashing the Firecracker binary on every node report would cost a read of
    // it per poll.
    compatibility: OnceLock<Option<Compatibility>>,
}

impl Worker {
    pub fn update_private_networks(&mut self, networks: Vec<Network>) {
        self.private_catalog = networks.into_iter().map(|n| (n.id, n)).collect();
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

        if self.private_api.is_some() && network::preflight_private().is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }

        if self.mode == RuntimeMode::DiagnosticUnjailed {
            capabilities.insert(Capability::SecretEnvironment);
        }

        if self.egress_authority && network::preflight().is_ok() {
            capabilities.insert(Capability::RestrictedEgress);
        }

        if self.drivers.gvisor() {
            capabilities.insert(Capability::Gvisor);
        }

        if self.drivers.gvisor_gpu() {
            capabilities.insert(Capability::GvisorGpus);
        }
        capabilities
    }

    fn restore_compatibility(&self) -> Option<Compatibility> {
        self.compatibility
            .get_or_init(|| {
                let runtime = self.drivers.runtime(Runtime::Firecracker).ok()?;
                checkpoint::compatibility(&runtime.firecracker().ok()?.firecracker).ok()
            })
            .clone()
    }

    pub fn inspect_node(&self) -> Result<Report> {
        let memory = capsid_host::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(Report {
            restore: self.restore_compatibility(),
            peer_network: self.admission.peer_network,
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(Scheduling {
                labels: Default::default(),
                public_egress: network::preflight().is_ok(),
                overhead_mib: SUPERVISOR_MEMORY_MIB,
                public_egress_mib: Budget::load()?.memory_mib(),
            }),
            execution_error: None,
            id: self.journal.node_id()?,
            boot_id: self.boot.clone(),
            architecture: ARCH.to_owned(),
            operating_system: OS.to_owned(),
            runtimes: self.drivers.runtimes(),
            diagnostic_unjailed: self.mode == RuntimeMode::DiagnosticUnjailed,
            minimum_isolation: self.drivers.minimum_isolation(),
            capacity: Capacity {
                logical_cpus: thread::available_parallelism()?.get(),
                memory_total_mib: memory.total_mib,
                memory_available_mib: memory.available_mib,
                storage_total_bytes: filesystem.f_blocks.saturating_mul(filesystem.f_frsize),
                storage_available_bytes: filesystem.f_bavail.saturating_mul(filesystem.f_frsize),
                gpus: self.drivers.gpus().len(),
            },
        })
    }

    pub fn bind_controller(&mut self, store: &ControllerStore) -> Result<()> {
        Ok(self.journal.bind_authority(&store.authority_epoch()?)?)
    }

    pub fn open(config: WorkerConfig) -> Result<Self> {
        let WorkerConfig {
            host:
                Host {
                    root,
                    mode,
                    mut drivers,
                    network,
                },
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

        capsid_host::private_directory(&root)?;
        let root = fs::canonicalize(root)?;
        for directory in [
            root.artifacts(),
            root.imports(),
            root.images(),
            root.attempts(),
            root.instances(),
            root.jails(),
        ] {
            capsid_host::private_directory(&directory)?;
        }

        if let Some(docker) = &mut drivers.docker {
            probe_docker(&root.gvisor_probes(), docker);
        }

        let journal = WorkerJournal::open(&root.worker_db())?;
        let peer_network = capsid_membership::p2p::peer_memory_reservation(&root)?;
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
            drivers,
            journal,
            boot: capsid_host::boot_id()?,
            children: Vec::new(),
            bootstrap_retries: HashMap::new(),
            containers_collected: None,
            history_cursor: None,
            admission: Admission::default(),
            network,
            compatibility: OnceLock::new(),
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

    pub fn enable_egress_authority(&mut self) {
        self.egress_authority = true;
    }
}

#[cfg(test)]
mod tests;
