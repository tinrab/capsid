//! Local admission, owned resources, and recovery of independent VM supervisors.

use std::{
    collections::{BTreeSet, HashMap},
    fs::{self, File},
    io::{self, Write},
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

use crate::{
    admission::{Reservations, UploadAllocation, UploadBudget},
    domain::{
        AttemptId, CleanupState, DesiredState, Instance, InstanceSpec, ObservedState,
        PendingReason, StartupStage, WorkerRecord,
    },
    fault, host, image,
    node::Capability,
    store::{ControllerStore, WorkerJournal},
    supervisor::{self, RuntimeMode, Snapshot, StopIntent, SupervisorConfig, VmmState},
};

mod admission;
mod intent;
mod launch;
mod reconcile;
mod retention;
mod runtime;
pub use intent::IntentStore;
pub(crate) use runtime::ManagementHandle;
pub(crate) use runtime::Runtime;

/// Host-selected binaries. Requests never select a privileged executable.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DriverPaths {
    /// Installed Cell executable, also used for independent supervisors.
    pub cell: PathBuf,
    /// Matching static VMM binary.
    pub firecracker: PathBuf,
    /// Matching jailer binary.
    pub jailer: PathBuf,
}

/// One local worker with an independent durable execution journal.
pub struct Worker {
    workspace_gateway: Option<crate::workspace::gateway::Handle>,
    private_gateway_kind: crate::private_network::GatewayKind,
    private_api: Option<PathBuf>,
    private_catalog:
        std::collections::BTreeMap<crate::domain::NetworkId, crate::private_network::Network>,
    remote_secret_source: Option<crate::cluster::secret_environment::Source>,
    remote_egress: Option<crate::cluster::egress::Source>,
    secret_key: Option<std::sync::Arc<crate::secrets::HostKey>>,
    root: PathBuf,
    mode: RuntimeMode,
    paths: DriverPaths,
    journal: WorkerJournal,
    boot: String,
    children: Vec<Child>,
    bootstrap_retries: HashMap<AttemptId, Instant>,
    history_cursor: Option<crate::domain::InstanceId>,
    reserved_auxiliary: Option<Reservations>,
    reserved_volumes: Option<Reservations>,
    reserved_publication_memory_mib: u64,
    peer_network: Option<cell_p2p::MemoryReservation>,
    network: crate::egress::NetworkOptions,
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
    pub(crate) fn configure_private_networks(
        &mut self,
        networks: Vec<crate::private_network::Network>,
    ) {
        self.private_catalog = networks.into_iter().map(|n| (n.id, n)).collect();
    }
    pub(crate) fn configure_private_api(&mut self, socket: PathBuf) {
        self.private_api = Some(socket);
    }

    pub(crate) fn configure_private_relay(&mut self, socket: PathBuf) {
        self.private_api = Some(socket);
        self.private_gateway_kind = crate::private_network::GatewayKind::WorkerRelay;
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
        if self.private_api.is_some() && crate::egress::preflight_private().is_ok() {
            capabilities.insert(Capability::PrivateNetworks);
        }
        if self.mode == RuntimeMode::DiagnosticUnjailed {
            capabilities.insert(Capability::SecretEnvironment);
        }
        if self.remote_egress.is_some() && crate::egress::preflight().is_ok() {
            capabilities.insert(Capability::RestrictedEgress);
        }
        capabilities
    }

    /// Inspect this worker without launching or changing any workload.
    pub(crate) fn inspect_node(&self) -> io::Result<crate::node::Inspection> {
        let (memory_total_mib, memory_available_mib) = crate::admission::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(crate::node::Inspection {
            peer_network: self.peer_network,
            capabilities: self.capabilities(),
            ingress: None,
            scheduling: Some(crate::node::Scheduling {
                history_version: Some(crate::retention::REMOTE_VERSION),
                jobs_version: Some(crate::job::REMOTE_VERSION),
                version: 1,
                labels: Default::default(),
                public_egress: crate::egress::preflight().is_ok(),
                overhead_mib: crate::domain::SUPERVISOR_MEMORY_MIB,
                public_egress_mib: crate::egress::Budget::load()?.memory_mib(),
            }),
            execution_error: self
                .remote_secret_source
                .as_ref()
                .and_then(|source| source.error()),
            id: self.journal.node_id().map_err(io::Error::other)?,
            boot_id: self.boot.clone(),
            architecture: std::env::consts::ARCH.to_owned(),
            operating_system: std::env::consts::OS.to_owned(),
            runtime: "firecracker".to_owned(),
            diagnostic_unjailed: self.mode == RuntimeMode::DiagnosticUnjailed,
            capacity: crate::node::Capacity {
                logical_cpus: std::thread::available_parallelism()?.get(),
                memory_total_mib,
                memory_available_mib,
                storage_total_bytes: filesystem.f_blocks.saturating_mul(filesystem.f_frsize),
                storage_available_bytes: filesystem.f_bavail.saturating_mul(filesystem.f_frsize),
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
    pub fn open(root: PathBuf, mode: RuntimeMode, paths: DriverPaths) -> io::Result<Self> {
        if mode == RuntimeMode::Jailed && !rustix::process::geteuid().is_root() {
            return Err(io::Error::other(
                "jailed worker requires privileged host setup; no automatic fallback to unjailed execution",
            ));
        }
        supervisor::private_directory(&root)?;
        let root = fs::canonicalize(root)?;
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
        let journal = WorkerJournal::open(&root.join("worker.db")).map_err(io::Error::other)?;
        let peer_network = crate::cluster::peer_memory_reservation(&root)?;
        let mut worker = Self {
            private_api: None,
            workspace_gateway: None,
            private_gateway_kind: Default::default(),
            private_catalog: Default::default(),
            remote_secret_source: None,
            remote_egress: None,
            secret_key: None,
            root,
            mode,
            paths,
            journal,
            boot: host::boot_id()?,
            children: Vec::new(),
            bootstrap_retries: HashMap::new(),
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
    pub(crate) fn configure_secret_key(
        &mut self,
        key: Option<std::sync::Arc<crate::secrets::HostKey>>,
    ) {
        self.secret_key = key;
    }

    pub(crate) fn configure_remote_secret_source(
        &mut self,
        source: crate::cluster::secret_environment::Source,
    ) {
        self.remote_secret_source = Some(source);
    }

    fn launch_environment(
        &self,
        instance: &Instance,
        store: &impl IntentStore,
    ) -> io::Result<Option<crate::secrets::LaunchEnvironment>> {
        match &self.remote_secret_source {
            Some(source) => source.fetch(instance),
            None => store.launch_environment(instance, self.secret_key.as_deref()),
        }
        .map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock
                && !crate::error::Category::retained(&error)
                    .is_some_and(crate::error::Category::is_terminal_startup_rejection)
            {
                PendingReason::SecretDeliveryUnavailable.into_io()
            } else {
                error
            }
        })
    }

    pub(crate) fn configure_remote_egress(&mut self, source: crate::cluster::egress::Source) {
        self.remote_egress = Some(source);
    }

    /// Set node-selected resolver and protected destinations before serving requests.
    pub fn configure_network(&mut self, options: crate::egress::NetworkOptions) -> io::Result<()> {
        options.validate()?;
        crate::egress::protection::publish(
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
