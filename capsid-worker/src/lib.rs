mod admission;
mod budget;
mod feed;
mod launch;
pub mod management;
mod reconcile;
mod retention;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::{
    collections::{BTreeSet, HashMap},
    env::consts::{ARCH, OS},
    fs,
    num::NonZeroU8,
    path::{Path, PathBuf},
    process::Child,
    sync::OnceLock,
    thread,
    time::Instant,
};

use capsid_attempt::network::NetworkOptions;
use capsid_checkpoint::{self as checkpoint, ledger};
use capsid_core::{ErrorReport, diagnostic, files, len_u64, procfs, units::GIB};
use capsid_egress_authority::Source;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{StateRoot, StorageOptions};
use capsid_model::{
    AttemptId, InstanceId, Runtime, RuntimeMode, checkpoint::Compatibility, time::BootId,
};
use capsid_network::{self as network, Budget, protection};
use capsid_placement::{
    node::{Capability, Capacity, DEFAULT_CPU_OVERCOMMIT, Report, Scheduling},
    reservation::SUPERVISOR_MEMORY_MIB,
};
use capsid_runtime::{DockerDriver, Drivers};
use capsid_worker_journal::WorkerJournal;
use rustix::{fs::statvfs, process};

use crate::admission::Admission;
pub use crate::{
    admission::reserved_memory_mib,
    budget::{HostBudget, Share, UploadAllocation},
    feed::InstanceFeed,
    launch::validate_image,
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

// Where a node keeps its state and how it runs instances.
pub struct Host {
    pub root: StateRoot,

    pub mode: RuntimeMode,

    pub drivers: Drivers,

    pub network: NetworkOptions,

    // How many vCPUs to promise for each CPU of the host.
    pub cpu_overcommit: NonZeroU8,

    pub storage: StorageOptions,
}

impl Host {
    pub fn new(root: StateRoot, mode: RuntimeMode, drivers: Drivers) -> Self {
        Self {
            root,
            mode,
            drivers,
            network: NetworkOptions::default(),
            cpu_overcommit: DEFAULT_CPU_OVERCOMMIT,
            storage: StorageOptions::default(),
        }
    }
}

pub struct WorkerConfig {
    pub host: Host,

    pub workspace_gateway: Option<InstanceFeed>,

    pub guest_gateway: Option<InstanceFeed>,

    // The gateway that guests' private connections go to.
    pub private_socket: Option<PathBuf>,

    // The network authority, which restricted egress needs.
    pub egress: Option<Source>,

    // The budget to share with the controller on this host.
    pub budget: Option<HostBudget>,
}

impl WorkerConfig {
    pub fn new(host: Host) -> Self {
        Self {
            host,
            workspace_gateway: None,
            guest_gateway: None,
            private_socket: None,
            egress: None,
            budget: None,
        }
    }
}

pub struct Worker {
    workspace_gateway: Option<InstanceFeed>,
    guest_gateway: Option<InstanceFeed>,
    private_socket: Option<PathBuf>,
    egress: Option<Source>,
    budget: HostBudget,
    pub root: StateRoot,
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
    cpu_overcommit: NonZeroU8,
}

// What a worker that only pretends to run its sandboxes has room for.
const SIMULATED_CAPACITY: Capacity = Capacity {
    logical_cpus: 256,
    vcpus: 1024,
    memory_total_mib: 1024 * 1024,
    memory_available_mib: 1024 * 1024,
    storage_total_bytes: 16 * 1024 * GIB,
    storage_available_bytes: 16 * 1024 * GIB,
    checkpoint_total_bytes: 4 * 1024 * GIB,
    checkpoint_free_bytes: 4 * 1024 * GIB,
    gpus: 0,
};

impl Worker {
    fn egress(&self) -> Result<&Source> {
        self.egress
            .as_ref()
            .ok_or_else(|| Error::unsupported("this worker has no network authority"))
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

        if self.private_socket.is_some() && network::preflight_private().is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }

        if self.egress.is_some() && network::preflight().is_ok() {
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

    pub(crate) fn vcpus(&self) -> Result<u64> {
        Ok(len_u64(thread::available_parallelism()?.get())
            .saturating_mul(u64::from(self.cpu_overcommit.get())))
    }

    fn capacity(&self) -> Result<Capacity> {
        if fault::simulated(&self.root) {
            return Ok(SIMULATED_CAPACITY);
        }

        let memory = procfs::meminfo()?;
        let filesystem = statvfs(&*self.root)?;
        let checkpoints = ledger::room(&self.root)?;
        Ok(Capacity {
            logical_cpus: thread::available_parallelism()?.get(),
            vcpus: self.vcpus()?,
            memory_total_mib: memory.total_mib,
            memory_available_mib: memory.available_mib,
            storage_total_bytes: filesystem.f_blocks.saturating_mul(filesystem.f_frsize),
            storage_available_bytes: filesystem.f_bavail.saturating_mul(filesystem.f_frsize),
            checkpoint_total_bytes: checkpoints.total,
            checkpoint_free_bytes: checkpoints.free,
            gpus: self.drivers.gpus().len(),
        })
    }

    pub fn inspect_node(&self) -> Result<Report> {
        Ok(Report {
            restore: self.restore_compatibility(),
            peer_network: self.budget.peer_network(),
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(Scheduling {
                labels: Default::default(),
                taints: Default::default(),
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
            capacity: self.capacity()?,
        })
    }

    pub fn open(config: WorkerConfig) -> Result<Self> {
        let WorkerConfig {
            host:
                Host {
                    root,
                    mode,
                    mut drivers,
                    network,
                    cpu_overcommit,
                    storage,
                },
            workspace_gateway,
            guest_gateway,
            private_socket,
            egress,
            budget,
        } = config;
        network.validate()?;
        if mode == RuntimeMode::Jailed && !process::geteuid().is_root() {
            return Err(Error::internal(
                "jailed worker requires privileged host setup; no automatic fallback to unjailed execution",
            ));
        }

        files::private_directory(&root)?;
        let root = StateRoot::new(fs::canonicalize(root)?);
        for directory in [
            root.artifacts(),
            root.imports(),
            root.images(),
            root.attempts(),
            root.instances(),
            root.jails(),
        ] {
            files::private_directory(&directory)?;
        }

        capsid_host::atomic_json(&root.storage_options(), &storage)?;
        if let Some(docker) = &mut drivers.docker {
            probe_docker(&root.gvisor_probes(), docker);
        }

        let journal = WorkerJournal::open(&root.worker_db())?;
        let budget = match budget {
            Some(budget) => budget,
            None => HostBudget::open(&root)?,
        };
        protection::publish(
            &root,
            network.protected_addresses.iter().copied(),
            Some(network.dns_upstream),
        )?;
        let worker = Self {
            private_socket,
            egress,
            budget,
            workspace_gateway,
            guest_gateway,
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
            cpu_overcommit,
            compatibility: OnceLock::new(),
        };
        worker.publish_reservations()?;
        Ok(worker)
    }
}

#[cfg(test)]
mod tests;
