mod admission;
mod budget;
mod feed;
mod gpu;
mod grants;
mod images;
mod launch;
pub mod management;
mod reconcile;
mod retention;
mod sleeping_ports;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::{
    collections::{BTreeSet, HashMap},
    env::consts::{ARCH, OS},
    fs,
    num::NonZeroU8,
    path::PathBuf,
    process::Child,
    sync::{Arc, OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};

use capsid_attempt::{
    keys::{self, KeyRequest, Keys, Lookup, NoKeys, Sealed},
    network::NetworkOptions,
};
use capsid_checkpoint::{self as checkpoint, keys::ensure_host_key, ledger, opened};
use capsid_core::{
    diagnostic::{Repeated, RepeatedBy},
    files, len_u64,
    throttle::Every,
    units::{GIB, KIB, MIB},
};
use capsid_egress_authority::Source;
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{DiskSpace, StateRoot, StorageOptions};
use capsid_model::{
    AttemptId, InstanceId, InstanceSpec, Runtime, RuntimeMode,
    checkpoint::Compatibility,
    load::Shortage,
    time::{BootId, UnixMillis},
};
use capsid_network::{self as network, Budget, protection};
use capsid_placement::{
    node::{Capability, Capacity, DEFAULT_CPU_OVERCOMMIT, Report, Scheduling},
    reservation::SUPERVISOR_MEMORY_MIB,
};
use capsid_runtime::{Drivers, RuntimeConfig, gpu::Options};
use capsid_worker_journal::WorkerJournal;
use rustix::process;
use tokio::sync::watch;

use crate::{
    admission::Admission, gpu::Monitor, reconcile::resume_image_removals,
    sleeping_ports::SleepingPorts,
};
pub use crate::{
    admission::reserved_memory,
    budget::{HostBudget, MemoryOptions, Share},
    feed::InstanceFeed,
    images::{ImageOptions, Missing, WorkerImages, prepare_images},
    launch::validate_launch,
    retention::admit_metadata,
    sleeping_ports::Sleepers,
};

const TIB: u64 = KIB * GIB;

const COLLECTION_INTERVAL: Duration = Duration::from_mins(1);

pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_mins(5);

// What a worker that only pretends to run its sandboxes has room for.
const SIMULATED_CAPACITY: Capacity = Capacity {
    logical_cpus: 256,
    vcpus: 1024,
    memory_total_mib: TIB / MIB,
    memory_sizes_mib: TIB / MIB,
    memory_reserved_mib: 0,
    memory_granted_mib: 0,
    memory_available_mib: TIB / MIB,
    storage_total_bytes: 16 * TIB,
    storage_available_bytes: 16 * TIB,
    checkpoint_total_bytes: 4 * TIB,
    checkpoint_free_bytes: 4 * TIB,
    gpus: Vec::new(),
};

// Where a node keeps its state and how it runs instances.
pub struct Host {
    pub root: StateRoot,

    pub mode: RuntimeMode,

    pub drivers: Drivers,

    pub network: NetworkOptions,

    // How many vCPUs to promise for each CPU of the host.
    pub cpu_overcommit: NonZeroU8,

    pub memory: MemoryOptions,

    pub storage: StorageOptions,

    pub images: ImageOptions,

    pub gpus: Options,

    // How long its sandboxes may take to fall asleep when the host goes down.
    pub shutdown_timeout: Duration,
}

impl Host {
    pub fn new(root: StateRoot, mode: RuntimeMode, drivers: Drivers) -> Self {
        Self {
            root,
            mode,
            drivers,
            network: NetworkOptions::default(),
            cpu_overcommit: DEFAULT_CPU_OVERCOMMIT,
            memory: MemoryOptions::default(),
            storage: StorageOptions::default(),
            images: ImageOptions::default(),
            gpus: Options::default(),
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }
}

pub struct WorkerConfig {
    pub host: Host,

    pub workspace_gateway: Option<InstanceFeed>,

    pub guest_gateway: Option<InstanceFeed>,

    // The gateway that guests' private connections go to.
    pub private_socket: Option<PathBuf>,

    // The way to the leader for the gateways of attempts whose network is
    // governed.
    pub egress: Option<Source>,

    // The budget to share with the controller on this host.
    pub budget: Option<HostBudget>,

    // Where the keys of the checkpoints this worker captures and restores,
    // and of the volumes it mounts, come from.
    pub keys: Arc<dyn Keys>,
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
            keys: Arc::new(NoKeys),
        }
    }
}

pub struct Worker {
    workspace_gateway: Option<InstanceFeed>,

    guest_gateway: Option<InstanceFeed>,

    private_socket: Option<PathBuf>,

    egress: Option<Source>,

    budget: HostBudget,

    keys: Arc<dyn Keys>,

    images: WorkerImages,

    pub root: StateRoot,

    pub mode: RuntimeMode,

    pub drivers: Drivers,

    journal: WorkerJournal,

    boot: BootId,

    children: Vec<Child>,

    supervisor_launches: HashMap<AttemptId, Instant>,

    containers_due: Every,

    images_due: Every,

    container_failures: Repeated,

    image_failures: Repeated,

    instance_failures: RepeatedBy<InstanceId>,

    history_failures: RepeatedBy<AttemptId>,

    history_cursor: Option<InstanceId>,

    admission: Admission,

    network: NetworkOptions,

    // Hashing the Firecracker binary on every node report would cost a read of
    // it per poll.
    compatibility: OnceLock<Vec<Compatibility>>,

    cpu_overcommit: NonZeroU8,

    gpus: Monitor,

    sleeping_ports: SleepingPorts,

    // Ends the thread that grants memory with the worker.
    _grants: Option<mpsc::Sender<()>>,
}

impl Worker {
    pub fn keys(&self) -> &dyn Keys {
        &*self.keys
    }

    // Hands the supervisor of `attempt` the key of each volume that `spec`'s
    // VM mounts, asking as the instance's current attempt, `asking`; false
    // while a key is still on its way from the leader.
    pub(crate) fn hand_over_volume_keys(
        &self,
        instance: InstanceId,
        asking: AttemptId,
        spec: &InstanceSpec,
        attempt: AttemptId,
    ) -> Result<bool> {
        if spec.runtime != Runtime::Firecracker {
            return Ok(true);
        }

        let mut ready = true;
        for mount in &spec.mounts {
            let request = KeyRequest {
                instance,
                attempt: asking,
                sealed: Sealed::Volume(mount.volume),
            };
            ready &= self.hand_over_key(request, attempt)?;
        }
        Ok(ready)
    }

    // Returns whether the supervisor of `attempt` has the key. A lookup hands a
    // key out once, so an attempt that waits for something else keeps the key it
    // was handed.
    pub(crate) fn hand_over_key(&self, request: KeyRequest, attempt: AttemptId) -> Result<bool> {
        let sealed = request.sealed;
        if keys::is_handed_over(&self.root, attempt, sealed)? {
            return Ok(true);
        }

        match self.keys.lookup(request) {
            Lookup::Ready(key) => {
                keys::hand_over(&self.root, attempt, sealed, &key)?;
                Ok(true)
            }
            Lookup::Waiting | Lookup::Refused(_) => Ok(false),
        }
    }

    pub fn images(&self) -> &WorkerImages {
        &self.images
    }

    pub fn watch_shortage(&self) -> watch::Receiver<Shortage> {
        self.budget.watch_shortage()
    }

    pub fn sleepers(&self) -> &Sleepers {
        self.sleeping_ports.sleepers()
    }

    fn egress(&self) -> Result<&Source> {
        self.egress
            .as_ref()
            .ok_or_else(|| Error::unsupported("this worker has no egress authority"))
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

        if self.private_socket.is_some() && network::preflight_private(self.mode).is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }

        if self.egress.is_some() && network::preflight(self.mode).is_ok() {
            capabilities.insert(Capability::EgressPolicies);
        }

        capabilities
    }

    fn restore_compatibility(&self) -> Vec<Compatibility> {
        self.compatibility
            .get_or_init(|| {
                [Runtime::Firecracker, Runtime::Gvisor]
                    .into_iter()
                    .filter_map(|runtime| self.drivers.runtime(runtime).ok())
                    .filter(|runtime| match runtime {
                        RuntimeConfig::Gvisor(settings) => settings.saves,
                        _ => true,
                    })
                    .filter_map(|runtime| checkpoint::compatibility(&runtime).ok())
                    .collect()
            })
            .clone()
    }

    pub(crate) fn vcpus(&self) -> Result<u64> {
        Ok(len_u64(thread::available_parallelism()?.get())
            .saturating_mul(u64::from(self.cpu_overcommit.get())))
    }

    fn capacity(&self) -> Result<Capacity> {
        if fault::simulated(&self.root) {
            return Ok(Capacity {
                gpus: self.gpus()?,
                ..SIMULATED_CAPACITY
            });
        }

        let memory = self.budget.room()?;
        let disk = DiskSpace::of(&self.root)?;
        let checkpoints = ledger::room(&self.root)?;
        Ok(Capacity {
            logical_cpus: thread::available_parallelism()?.get(),
            vcpus: self.vcpus()?,
            memory_total_mib: memory.memory_mib,
            memory_sizes_mib: memory.sizes_mib,
            memory_reserved_mib: self.budget.reserved_mib(),
            memory_granted_mib: memory.granted_mib,
            memory_available_mib: memory.available_mib,
            storage_total_bytes: disk.total_bytes,
            storage_available_bytes: disk.available_bytes,
            checkpoint_total_bytes: checkpoints.total,
            checkpoint_free_bytes: checkpoints.free,
            gpus: self.gpus()?,
        })
    }

    pub fn inspect_node(&self) -> Result<Report> {
        Ok(Report {
            restore: self.restore_compatibility(),
            peer_network: self.budget.peer_network(),
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(Scheduling {
                public_egress: network::preflight(self.mode).is_ok(),
                overhead_mib: SUPERVISOR_MEMORY_MIB,
                public_egress_mib: Budget::load()?.memory_mib(),
                gpu_headroom_percent: self.gpus.headroom_percent,
            }),
            execution_error: None,
            leaving_ms: None,
            id: self.journal.node_id()?,
            boot_id: self.boot,
            architecture: ARCH.to_owned(),
            operating_system: OS.to_owned(),
            runtimes: self.drivers.runtimes(),
            guest_assets: self
                .drivers
                .guest_assets
                .as_ref()
                .map(|assets| assets.fingerprint.clone()),
            mode: self.mode,
            capacity: self.capacity()?,
            settled_at: self.journal.settled_at(UnixMillis::now())?,
        })
    }

    pub fn open(config: WorkerConfig) -> Result<Self> {
        let WorkerConfig {
            host:
                Host {
                    root,
                    mode,
                    drivers,
                    network,
                    cpu_overcommit,
                    memory,
                    storage,
                    gpus,
                    ..
                },
            workspace_gateway,
            guest_gateway,
            private_socket,
            egress,
            budget,
            keys,
        } = config;
        network.validate()?;
        if mode == RuntimeMode::Jailed && !process::geteuid().is_root() {
            return Err(Error::internal("a jailed worker must run as root"));
        }

        files::private_directory(&root)?;
        let root = StateRoot::new(fs::canonicalize(root)?);
        for directory in [
            root.artifacts(),
            root.images(),
            root.attempts(),
            root.instances(),
            root.jails(),
            root.gvisor_images(),
            root.stored_instances(),
        ] {
            files::private_directory(&directory)?;
        }

        capsid_host::atomic_json(&root.storage_options(), &storage)?;
        ensure_host_key(&root)?;
        opened::discard_earlier(&root)?;
        let journal = WorkerJournal::open(&root.worker_db())?;
        let budget = match budget {
            Some(budget) => budget,
            None => HostBudget::open(&root, memory)?,
        };
        protection::publish(
            &root,
            network.protected_addresses.iter().copied(),
            Some(network.dns_upstream),
        )?;
        let gpus = Monitor::start(&root, &drivers, gpus);
        if drivers.gvisor.is_some() {
            resume_image_removals(&root)?;
        }

        let grants = match &drivers.systemd {
            Some(units) if budget.overcommits() => {
                Some(grants::start(units.clone(), budget.clone()))
            }
            None if budget.overcommits() => {
                return Err(Error::unsupported(
                    "memory overcommit needs a systemd manager, which holds sandboxes to the memory they are granted",
                ));
            }
            _ => None,
        };
        let worker = Self {
            images: WorkerImages::new(&root, &drivers, &budget),
            private_socket,
            egress,
            budget,
            keys,
            workspace_gateway,
            guest_gateway,
            root,
            mode,
            drivers,
            journal,
            boot: capsid_host::boot_id()?,
            children: Vec::new(),
            supervisor_launches: HashMap::new(),
            containers_due: Every::new(COLLECTION_INTERVAL),
            images_due: Every::new(COLLECTION_INTERVAL),
            container_failures: Repeated::default(),
            image_failures: Repeated::default(),
            instance_failures: RepeatedBy::default(),
            history_failures: RepeatedBy::default(),
            history_cursor: None,
            admission: Admission::default(),
            network,
            cpu_overcommit,
            compatibility: OnceLock::new(),
            gpus,
            sleeping_ports: SleepingPorts::default(),
            _grants: grants,
        };
        worker.publish_reservations()?;
        Ok(worker)
    }
}

#[cfg(test)]
mod tests;
