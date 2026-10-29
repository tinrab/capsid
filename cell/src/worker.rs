//! Local admission, owned resources, and recovery of independent VM supervisors.

use std::{
    collections::HashMap,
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
    store::{ControllerStore, WorkerJournal},
    supervisor::{self, RuntimeMode, Snapshot, StopIntent, SupervisorConfig, VmmState},
};

mod intent;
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

    /// Inspect this worker without launching or changing any workload.
    pub(crate) fn inspect_node(&self) -> io::Result<crate::node::Inspection> {
        let (memory_total_mib, memory_available_mib) = crate::admission::host_memory()?;
        let filesystem = rustix::fs::statvfs(&self.root)?;
        Ok(crate::node::Inspection {
            peer_network: self.peer_network,
            workspace_data_version: self
                .workspace_gateway
                .as_ref()
                .map(|_| crate::workspace::data::VERSION),
            workspace_storage_version: Some(cell_protocol::workspace::VERSION),
            private_network_version: (self.private_api.is_some()
                && crate::egress::preflight_private().is_ok())
            .then_some(crate::private_network::VERSION),
            secret_environment_version: (self.mode == RuntimeMode::DiagnosticUnjailed)
                .then_some(crate::secrets::ENVIRONMENT_VERSION),
            restricted_egress_version: (self.remote_egress.is_some()
                && crate::egress::preflight().is_ok())
            .then_some(crate::cluster::egress::VERSION),
            ingress: None,
            remote_volume_version: None,
            management_version: Some(crate::remote_management::VERSION),
            remote_copy_version: Some(cell_protocol::copy::VERSION),
            attachment_version: Some(crate::cluster::attachments::VERSION),
            scheduling: Some(crate::node::Scheduling {
                history_version: Some(crate::retention::REMOTE_VERSION),
                jobs_version: Some(crate::job::REMOTE_VERSION),
                version: 1,
                labels: Default::default(),
                public_egress: crate::egress::preflight().is_ok(),
                overhead_mib: 128,
                public_egress_mib: crate::egress::Budget::load()?.memory_mib(),
            }),
            execution_version: Some(crate::execution::VERSION),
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
        crate::disk::check_application_upgrade(&root)?;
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

    /// Account for builder and management VMs before application admission.
    pub(crate) fn reserve_auxiliary(&mut self, resources: Option<Reservations>) {
        self.reserved_auxiliary = resources;
    }

    pub(crate) fn auxiliary(&self) -> Option<Reservations> {
        Some(
            self.reserved_auxiliary?
                + self.reserved_volumes?
                + Reservations {
                    memory_mib: self
                        .peer_network
                        .map_or(0, |reservation| reservation.memory_mib)
                        + if self.remote_egress.is_some() {
                            crate::cluster::egress::MEMORY_MIB
                        } else {
                            0
                        },
                    disk_bytes: 0,
                },
        )
    }

    /// Retain the peer runtime's admission promise for this worker's lifetime.
    pub(crate) fn reserve_peer_network(
        &mut self,
        reservation: Option<cell_p2p::MemoryReservation>,
    ) -> io::Result<()> {
        if let Some(reservation) = reservation {
            let (total, available) = crate::admission::host_memory()?;
            if !reservation.validate(total) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid peer networking memory reservation",
                ));
            }
            let extra = reservation
                .memory_mib
                .saturating_sub(self.peer_network.map_or(0, |old| old.memory_mib));
            if !Reservations::default().fits_memory(available, extra) {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "insufficient host memory for peer networking",
                ));
            }
        }
        self.peer_network = reservation;
        Ok(())
    }

    /// Configure networking on the same actor that admits local work.
    pub(crate) fn configure_peer_profile(
        &mut self,
        config: &cell_p2p::Config,
        all: &[Instance],
    ) -> io::Result<()> {
        let config = crate::cluster::normalize_peer_profile(config)?;
        let extra_protection = config.ip_addresses().into_iter().filter_map(|ip| match ip {
            std::net::IpAddr::V4(ip) => Some(ip),
            _ => None,
        });
        crate::egress::protection::publish(
            &self.root,
            extra_protection,
            Some(self.network.dns_upstream),
        )?;
        let reservation = config.memory_reservation().map_err(io::Error::other)?;
        let previous = self.peer_network;
        let extra = reservation
            .memory_mib
            .saturating_sub(previous.map_or(0, |old| old.memory_mib));
        self.admit_capacity(extra, self.reservations(all, None)?, 0)
            .map_err(|error| io::Error::new(io::ErrorKind::WouldBlock, error))?;
        self.reserve_peer_network(Some(reservation))?;
        if let Err(error) = crate::cluster::install_peer_profile(&self.root, &config) {
            self.peer_network = previous;
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn reserve_acquisitions(&mut self, resources: Reservations) {
        self.reserved_acquisitions = resources;
    }

    pub(crate) fn acquisition_fits(&self, all: &[Instance]) -> io::Result<bool> {
        let Some(auxiliary) = self.auxiliary() else {
            return Ok(false);
        };
        let shared = self.reservations(all, None)?
            + auxiliary
            + Reservations {
                memory_mib: self.reserved_publication_memory_mib,
                disk_bytes: 0,
            };
        let needed = crate::pull::ACQUISITION_RESERVATION;
        let (total, available) = crate::admission::host_memory()?;
        let disk = rustix::fs::statvfs(&self.root)?;
        Ok(shared.fits_memory(total, needed.memory_mib)
            && Reservations::default().fits_memory(available, needed.memory_mib)
            && shared.fits_disk(
                disk.f_bavail.saturating_mul(disk.f_frsize),
                needed.disk_bytes,
            ))
    }

    pub(crate) fn reserve_publications(&mut self, memory_mib: u64) {
        self.reserved_publication_memory_mib = memory_mib;
    }

    pub(crate) fn admit_replacement(
        &self,
        resources: &crate::domain::ResourceLimits,
        egress: crate::egress::EgressPolicy,
        private_network: bool,
        all: &[Instance],
    ) -> io::Result<()> {
        crate::retention::admit_metadata(&self.root)?;
        self.admit_cpus(resources, all, None)?;
        self.admit_capacity(
            crate::domain::reserved_memory_mib(resources, egress, private_network)?,
            self.reservations(all, None)?,
            u64::from(resources.writable_mib),
        )
        .map_err(|error| io::Error::new(io::ErrorKind::WouldBlock, error))
    }

    pub(crate) fn admit_publication(
        &self,
        all: &[Instance],
        additional_mib: u64,
    ) -> io::Result<()> {
        self.admit_capacity(
            crate::publication::RESERVATION_MIB + additional_mib,
            self.reservations(all, None)?,
            0,
        )
    }

    /// A journal reservation precedes preparation and every external launch.
    /// Unadmitted intent owns no compute; missing recovery proof stays reserved.
    fn holds_reservation(&self, instance: &Instance) -> io::Result<bool> {
        if let Some(record) = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
        {
            if record.instance != instance.id || record.attempt != instance.attempt {
                return Err(io::Error::other(
                    "resource reservation changed instance owner",
                ));
            }
            return Ok(record.cleanup == CleanupState::Pending);
        }
        if matches!(
            instance.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                ..
            } | ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        ) {
            return self
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .try_exists();
        }
        Ok(true)
    }

    /// Commit the capacity claim before preparation, serialized by the worker actor.
    pub(crate) fn reserve_attempt(&mut self, instance: &Instance) -> io::Result<()> {
        if let Some(record) = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
        {
            if record.instance != instance.id
                || record.attempt != instance.attempt
                || record.cleanup != CleanupState::Pending
            {
                return Err(io::Error::other(
                    "terminated or foreign attempt cannot acquire resources",
                ));
            }
            return Ok(());
        }
        self.journal
            .save(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot.clone(),
                supervisor: None,
                observed: ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: None,
                },
                cleanup: CleanupState::Pending,
            })
            .map_err(io::Error::other)
    }

    /// Held application promises used by every admission path. Existing backing
    /// files already consume free disk; queued intent does not reserve resources.
    pub(crate) fn reservations(
        &self,
        instances: &[Instance],
        exclude: Option<crate::domain::InstanceId>,
    ) -> io::Result<Reservations> {
        let mut resources = self.uploads.reservations() + self.reserved_acquisitions;
        let local = self.journal.node_id().map_err(io::Error::other)?;
        for instance in instances {
            if instance.worker.is_some_and(|node| node != local)
                || Some(instance.id) == exclude
                || matches!(instance.observed, ObservedState::Removed)
            {
                continue;
            }
            if !self.holds_reservation(instance)? {
                continue;
            }
            let path = self
                .root
                .join("instances")
                .join(instance.id.to_string())
                .join("private.ext4");
            let allocated = match fs::symlink_metadata(path) {
                Ok(metadata) if metadata.is_file() => metadata.blocks().saturating_mul(512),
                Ok(_) => {
                    return Err(io::Error::other(
                        "instance writable backing is not a regular file",
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => return Err(error),
            };
            resources += Reservations {
                memory_mib: instance.spec.reserved_memory_mib()?,
                disk_bytes: (u64::from(instance.spec.resources.writable_mib) * 1024 * 1024)
                    .saturating_sub(allocated),
            };
        }
        Ok(resources)
    }

    /// Serialized with application and helper admission by the control actor.
    pub(crate) fn reserve_upload(
        &mut self,
        bytes: u64,
        all: &[Instance],
    ) -> io::Result<UploadAllocation> {
        let auxiliary = self.auxiliary().ok_or_else(|| io::Error::new(
            io::ErrorKind::WouldBlock, "shared resource reservations are unavailable; retry after node state can be inspected"))?;
        let shared = self.reservations(all, None)? + auxiliary;
        let disk = rustix::fs::statvfs(&self.root)?;
        let block = std::num::NonZeroU64::new(disk.f_frsize)
            .ok_or_else(|| io::Error::other("filesystem reported a zero allocation block size"))?
            .get();
        let reserved = bytes
            .div_ceil(block)
            .checked_mul(block)
            .ok_or_else(|| io::Error::other("artifact reservation overflow"))?;
        if !shared.fits_disk(disk.f_bavail.saturating_mul(block), reserved) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "insufficient unreserved disk capacity for artifact staging and cleanup headroom",
            ));
        }
        self.uploads.claim(bytes, reserved)
    }

    /// Validate a resolved specification at the API boundary before durable creation.
    pub(crate) fn validate_egress(&self, policy: crate::egress::EgressPolicy) -> io::Result<()> {
        if matches!(policy, crate::egress::EgressPolicy::Restricted(_))
            && self.remote_egress.is_none()
            && (self.private_api.is_none()
                || self.private_gateway_kind != crate::private_network::GatewayKind::ControllerApi)
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "restricted egress requires an authenticated network authority adapter",
            ));
        }
        if policy != crate::egress::EgressPolicy::None {
            crate::egress::preflight()?;
        }
        Ok(())
    }

    /// Validate a resolved specification at the API boundary before durable creation.
    pub fn validate(&self, spec: &InstanceSpec) -> io::Result<()> {
        self.validate_image(spec)?;
        for mount in &spec.mounts {
            let backing = crate::volume_jobs::directory(&self.root, mount.volume).join("data.ext4");
            crate::volume_jobs::check_backend(&backing)?;
            if !fs::symlink_metadata(backing)?.is_file() {
                return Err(io::Error::other(
                    "volume backing is missing or not a regular file",
                ));
            }
        }
        if spec.private_network.is_some() {
            crate::egress::preflight_private()?;
        }
        self.validate_egress(spec.egress)
    }

    /// Validate image and process input without assuming execution is on this host.
    pub(crate) fn validate_image(&self, spec: &InstanceSpec) -> io::Result<()> {
        crate::secrets::validate_bindings(&spec.secret_environment, &spec.env)?;
        if !spec.secret_environment.is_empty() && self.mode != RuntimeMode::DiagnosticUnjailed {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "managed secret environments currently require the diagnostic direct supervisor",
            ));
        }
        crate::restart::validate(spec.restart, spec.auto_remove)?;
        spec.validate_storage()?;
        crate::domain::validate_launch_input(&spec.name, &spec.resources, &spec.argv, &spec.env)?;
        crate::ports::validate(&spec.published_ports)?;
        let tcp_ports = spec.tcp_ports()?;
        if let Some(attachment) = &spec.private_network {
            attachment.validate()?;
        }
        if !image::valid_content_id(&spec.image) {
            return Err(io::Error::other("invalid imported image identity"));
        }
        spec.process.validate()?;
        let capabilities = image::runtime_capabilities(
            &self
                .root
                .join("images")
                .join(&spec.image)
                .join("prepared.json"),
        )
        .map_err(io::Error::other)?;
        if !tcp_ports.is_empty() && !capabilities.tcp_forwarding {
            return Err(io::Error::other(
                "image runtime does not support declared TCP forwarding",
            ));
        }
        if spec.private_network.is_some() && !capabilities.private_network {
            return Err(io::Error::other(
                "image runtime does not support private networking; rebuild guest assets and prepare a new image",
            ));
        }
        if spec.process.readiness.as_ref().is_some_and(|probe| {
            matches!(probe, cell_protocol::ReadinessProbe::Http { .. })
                || !spec.published_ports.is_empty()
                || spec
                    .private_network
                    .as_ref()
                    .is_some_and(|a| !a.provide.is_empty())
        }) && !capabilities.readiness
        {
            return Err(io::Error::other(
                "image runtime does not support monitored readiness and publication gating; rebuild guest assets and prepare a new image",
            ));
        }
        if !spec.mounts.is_empty() && !capabilities.volumes {
            return Err(io::Error::other(
                "image runtime does not support local volumes; rebuild guest assets and prepare the image again",
            ));
        }
        let request = cell_protocol::GuestRequest {
            version: cell_protocol::VERSION,
            attempt_id: "00000000-0000-0000-0000-000000000000".to_owned(),
            request_id: "main-launch".to_owned(),
            action: cell_protocol::GuestAction::Launch {
                workspaces: Vec::new(),
                argv: spec.argv.clone(),
                env: spec.env.clone(),
                settings: spec.process.clone(),
            },
        };
        let mut frame = Vec::new();
        cell_protocol::write_frame(&mut frame, &request)?;
        if spec.argv.is_empty() || spec.argv[0].is_empty() {
            return Err(io::Error::other(
                "invalid application arguments or environment",
            ));
        }
        Ok(())
    }

    /// Reconcile each retained instance. Existing attempts are adopted or stopped, never silently rerun.
    pub fn reconcile(&mut self, store: &mut impl IntentStore) -> io::Result<()> {
        self.children.retain_mut(|child| match child.try_wait() {
            Ok(Some(_)) => false,
            Ok(None) => true,
            Err(error) => {
                eprintln!("supervisor child {}: {error}", child.id());
                true
            }
        });
        let instances = store.instances()?;
        if let Some(gateway) = &self.workspace_gateway {
            gateway.update(
                &instances,
                self.journal.node_id().map_err(io::Error::other)?,
            );
        }
        self.bootstrap_retries.retain(|attempt, _| {
            instances
                .iter()
                .any(|instance| instance.attempt == *attempt)
        });
        for instance in &instances {
            if store.management_busy(instance.id)?
                || store.checkpoint_capture_pending(instance.id)?
            {
                continue;
            }
            if let Err(error) = self.reconcile_one(instance, &instances, store) {
                eprintln!("worker instance {}: {error}", instance.id);
            }
        }
        Ok(())
    }

    fn reconcile_one(
        &mut self,
        instance: &Instance,
        all: &[Instance],
        store: &mut impl IntentStore,
    ) -> io::Result<()> {
        let directory = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string());
        let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
            Ok(value)
                if value.attempt == instance.attempt
                    && matches!(
                        value.schema_version,
                        1 | 2 | 4 | 5 | supervisor::SNAPSHOT_VERSION
                    ) =>
            {
                Some(value)
            }
            Ok(_) => {
                return Err(io::Error::other(
                    "supervisor snapshot identity does not match",
                ));
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let snapshot = if let Some(observed) = &snapshot
            && observed.host_boot_id == self.boot
            && !host::process_is_live(&observed.supervisor)?
        {
            let final_snapshot: Snapshot = host::read_json(&directory.join("status.json"))?;
            if final_snapshot.attempt != observed.attempt
                || final_snapshot.supervisor != observed.supervisor
                || final_snapshot.host_boot_id != observed.host_boot_id
                || !matches!(
                    final_snapshot.schema_version,
                    1 | 2 | 4 | 5 | supervisor::SNAPSHOT_VERSION
                )
            {
                return Err(io::Error::other(
                    "supervisor snapshot changed owners during recovery",
                ));
            }
            crate::disk::recover_formatter(&self.root, instance.id, &final_snapshot)?;
            Some(final_snapshot)
        } else {
            snapshot
        };
        let mut journal = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?;
        if journal
            .as_ref()
            .is_some_and(|record| record.cleanup == CleanupState::TerminationConfirmed)
        {
            self.finish_egress(instance, store)?;
        }
        if let Some(record) = &mut journal
            && record.host_boot_id != self.boot
        {
            // Processes from a previous host boot cannot still execute. Keep
            // this proof even if their supervisor metadata was never published.
            record.cleanup = CleanupState::TerminationConfirmed;
            self.journal.save(record).map_err(io::Error::other)?;
            let observation = ObservedState::Stopped { outcome: None };
            if instance.desired == DesiredState::Running {
                store.observe(
                    instance.id,
                    instance.attempt,
                    ObservedState::Unknown {
                        reason: "host reboot interrupted execution; application outcome is unknown"
                            .to_owned(),
                    },
                )?;
                return Ok(());
            }
            store.observe(instance.id, instance.attempt, observation)?;
        }
        if instance.desired == DesiredState::Absent {
            if self.live(&snapshot)? {
                return self.stop(instance, &directory);
            }
            let mut record = journal.unwrap_or_else(|| WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot.clone(),
                supervisor: snapshot.as_ref().map(|s| s.supervisor.clone()),
                observed: instance.observed.clone(),
                cleanup: CleanupState::Pending,
            });
            if record.cleanup == CleanupState::Pending {
                self.confirm_stopped(instance, &snapshot)?;
                self.finish_egress(instance, store)?;
            }
            let _disk = crate::disk::DiskLease::begin_removal(
                &self.root,
                crate::disk::Disk::Instance(instance.id),
            )?;
            fault::checkpoint(&self.root, "worker_deleting", instance.attempt)?;
            for attempt in store.attempts(instance.id)? {
                if attempt.id != instance.attempt {
                    let previous = self.journal.get(attempt.id).map_err(io::Error::other)?;
                    if previous.is_none_or(|record| {
                        record.instance != instance.id || record.cleanup == CleanupState::Pending
                    }) {
                        return Err(io::Error::other(
                            "prior attempt cleanup has no termination proof",
                        ));
                    }
                }
                crate::disk::collect_attempt(&self.root, attempt.id)?;
                let owned = self.root.join("attempts").join(attempt.id.to_string());
                if owned.try_exists()? {
                    fs::remove_dir_all(owned)?;
                }
                let jail = self
                    .root
                    .join("jails/firecracker")
                    .join(attempt.id.to_string());
                if jail.try_exists()? {
                    fs::remove_dir_all(jail)?;
                }
                if attempt.id != instance.attempt {
                    for parent in [
                        self.root.join("attempts"),
                        self.root.join("jails/firecracker"),
                    ] {
                        if parent.exists() {
                            File::open(parent)?.sync_all()?;
                        }
                    }
                    if let Some(mut previous) =
                        self.journal.get(attempt.id).map_err(io::Error::other)?
                    {
                        previous.cleanup = CleanupState::ResourcesRemoved;
                        self.journal.save(&previous).map_err(io::Error::other)?;
                    }
                }
            }
            fault::checkpoint(&self.root, "worker_deleted_attempt", instance.attempt)?;
            let private = self.root.join("instances").join(instance.id.to_string());
            if private.exists() {
                fs::remove_dir_all(private)?;
            }
            for parent in [
                self.root.join("attempts"),
                self.root.join("instances"),
                self.root.join("jails/firecracker"),
            ] {
                if parent.exists() {
                    File::open(parent)?.sync_all()?;
                }
            }
            record.observed = ObservedState::Removed;
            record.cleanup = CleanupState::ResourcesRemoved;
            self.journal.save(&record).map_err(io::Error::other)?;
            store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
            return Ok(());
        }
        if let Some(snapshot) = &snapshot {
            let valid_boot = snapshot.host_boot_id == self.boot;
            if valid_boot {
                if !host::process_is_live(&snapshot.supervisor)?
                    && matches!(snapshot.vmm, VmmState::Running { .. })
                {
                    // A dead supervisor cannot enforce guest/network lifetime.
                    // Stop its owned VMM while keeping the application unknown.
                    self.stop(instance, &directory)?;
                }
                let owned_service = self.service_owns(instance, snapshot)?;
                if owned_service && self.live(&Some(snapshot.clone()))? {
                    fault::checkpoint(&self.root, "worker_adopting", instance.attempt)?;
                }
                let mut observed = snapshot.observed.clone();
                if !matches!(snapshot.vmm, VmmState::Exited { .. })
                    && !matches!(
                        snapshot.observed,
                        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                    )
                    && (!host::process_is_live(&snapshot.supervisor)? || !owned_service)
                {
                    observed = ObservedState::Unknown {
                        reason: "supervisor or service ownership could not be established before confirming VMM termination"
                            .to_owned(),
                    };
                }
                self.journal
                    .save(&WorkerRecord {
                        instance: instance.id,
                        attempt: instance.attempt,
                        host_boot_id: self.boot.clone(),
                        supervisor: Some(snapshot.supervisor.clone()),
                        observed: observed.clone(),
                        cleanup: journal
                            .as_ref()
                            .map_or(CleanupState::Pending, |record| record.cleanup),
                    })
                    .map_err(io::Error::other)?;
                store.observe(instance.id, instance.attempt, observed)?;
            }
        }
        // An unknown application result does not prevent collecting execution
        // resources and fencing its grant once termination is actually proven.
        if !journal
            .as_ref()
            .is_some_and(|record| record.cleanup != CleanupState::Pending)
            && (matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) || snapshot.as_ref().is_some_and(|snapshot| {
                matches!(instance.observed, ObservedState::Unknown { .. })
                    || matches!(
                        snapshot.observed,
                        ObservedState::Stopped { .. }
                            | ObservedState::Failed { .. }
                            | ObservedState::Unknown { .. }
                    )
            }))
            && !self.live(&snapshot)?
        {
            self.confirm_stopped(instance, &snapshot)?;
            self.finish_egress(instance, store)?;
            journal = self
                .journal
                .get(instance.attempt)
                .map_err(io::Error::other)?;
        }
        if (instance.spec.auto_remove || instance.worker.is_some())
            && journal
                .as_ref()
                .is_some_and(|record| record.cleanup != CleanupState::Pending)
        {
            let current = store.instance(instance.id)?;
            if matches!(
                current.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                let read = |name: &str| -> io::Result<crate::logs::RetainedLog> {
                    let log: crate::logs::RetainedLog = match host::read_json(&directory.join(name))
                    {
                        Ok(log) => log,
                        Err(error) if error.kind() == io::ErrorKind::NotFound => Default::default(),
                        Err(error) => return Err(error),
                    };
                    log.validate()?;
                    Ok(log)
                };
                let application = read("application-log.json")?;
                let serial = read("serial-log.json")?;
                fault::checkpoint(&self.root, "worker_auto_remove", instance.attempt)?;
                if store.complete(instance.id, instance.attempt, &application, &serial)? {
                    fault::checkpoint(
                        &self.root,
                        "worker_auto_remove_committed",
                        instance.attempt,
                    )?;
                }
                return Ok(());
            }
        }
        if instance.desired == DesiredState::Stopped {
            let termination_confirmed = journal
                .as_ref()
                .is_some_and(|record| record.cleanup != CleanupState::Pending);
            if !termination_confirmed && directory.join("supervisor.json").exists() {
                self.stop(instance, &directory)?;
            }
            if self.live(&snapshot)? {
                return self.stop(instance, &directory);
            }
            if !termination_confirmed
                && snapshot.is_none()
                && directory.join("launch.intent").exists()
            {
                self.retry_bootstrap(instance, store)?;
                return Ok(());
            }
            if !termination_confirmed {
                self.confirm_stopped(instance, &snapshot)?;
                self.finish_egress(instance, store)?;
            }
            if !matches!(
                instance.observed,
                ObservedState::Stopped { .. } | ObservedState::Failed { .. }
            ) {
                store.observe(
                    instance.id,
                    instance.attempt,
                    ObservedState::Stopped { outcome: None },
                )?;
            }
            return Ok(());
        }
        if !matches!(instance.observed, ObservedState::Pending { .. }) {
            return Ok(());
        }
        if instance.worker.is_some() {
            match fs::symlink_metadata(
                self.root
                    .join("images")
                    .join(&instance.spec.image)
                    .join("prepared.json"),
            ) {
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
                Err(error) => return Err(error),
                Ok(_) => {}
            }
        }
        if directory.join("launch.intent").exists() {
            if snapshot.is_none() {
                self.retry_bootstrap(instance, store)?;
            }
            return Ok(());
        }
        if let Err(error) = fault::admit(&self.root, instance.attempt)
            .and_then(|()| self.validate(&instance.spec))
            .and_then(|()| self.admit(instance, all))
        {
            if error.kind() == io::ErrorKind::WouldBlock {
                let pending = ObservedState::Pending {
                    stage: match instance.observed {
                        ObservedState::Pending { stage, .. } => stage,
                        _ => StartupStage::Admission,
                    },
                    reason: Some(
                        PendingReason::from_io(&error).unwrap_or(PendingReason::ResourceCapacity),
                    ),
                };
                if instance.observed != pending {
                    store.observe(instance.id, instance.attempt, pending)?;
                }
                return Ok(());
            }
            store.observe(
                instance.id,
                instance.attempt,
                ObservedState::Failed {
                    code: crate::error::Category::retained(&error),
                    stage: StartupStage::Admission,
                    reason: error.to_string(),
                },
            )?;
            return Ok(());
        }
        self.reserve_attempt(instance)?;
        fault::checkpoint(&self.root, "worker_reserved", instance.attempt)?;
        if let Err(error) = self.prepare_and_launch(instance, store) {
            if error.kind() == io::ErrorKind::WouldBlock
                && !crate::error::Category::retained(&error)
                    .is_some_and(crate::error::Category::is_terminal_startup_rejection)
                && !directory.join("launch.intent").exists()
            {
                let pending = ObservedState::Pending {
                    stage: StartupStage::Preparation,
                    reason: Some(
                        PendingReason::from_io(&error)
                            .unwrap_or(PendingReason::PreparationUnavailable),
                    ),
                };
                if instance.observed != pending {
                    store.observe(instance.id, instance.attempt, pending)?;
                }
                return Ok(());
            }
            // No launch is replayed after an uncertain external process-creation response.
            let observed = if directory.join("launch.intent").exists() {
                ObservedState::Unknown {
                    reason: format!("launch did not complete: {error}"),
                }
            } else {
                ObservedState::Failed {
                    code: crate::error::Category::retained(&error),
                    stage: StartupStage::Preparation,
                    reason: error.to_string(),
                }
            };
            store.observe(instance.id, instance.attempt, observed)?;
        }
        Ok(())
    }

    fn live(&self, snapshot: &Option<Snapshot>) -> io::Result<bool> {
        let Some(snapshot) = snapshot else {
            return Ok(false);
        };
        if snapshot.host_boot_id != self.boot {
            return Ok(false);
        }
        if host::process_is_live(&snapshot.supervisor)? {
            return Ok(true);
        }
        match &snapshot.vmm {
            VmmState::Running { process } => host::process_is_live(process),
            _ => Ok(false),
        }
    }

    fn service_owns(&self, instance: &Instance, snapshot: &Snapshot) -> io::Result<bool> {
        if self.mode != RuntimeMode::Jailed || matches!(snapshot.vmm, VmmState::Exited { .. }) {
            return Ok(true);
        }
        let output = Command::new("systemctl")
            .args([
                "show",
                "--property=MainPID",
                "--property=ControlGroup",
                "--property=ActiveState",
            ])
            .arg(instance.attempt.unit_name())
            .output()?;
        if !output.status.success() {
            return Ok(false);
        }
        let properties = String::from_utf8_lossy(&output.stdout);
        let property = |name: &str| properties.lines().find_map(|line| line.strip_prefix(name));
        let cgroup = format!("/system.slice/{}", instance.attempt.unit_name());
        if property("MainPID=").and_then(|pid| pid.parse::<u32>().ok())
            != Some(snapshot.supervisor.pid)
            || property("ControlGroup=") != Some(cgroup.as_str())
            || !matches!(property("ActiveState="), Some("active" | "activating"))
        {
            return Ok(false);
        }
        if let VmmState::Running { process } = &snapshot.vmm {
            let membership = match fs::read_to_string(format!("/proc/{}/cgroup", process.pid)) {
                Ok(value) => value,
                Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
                Err(error) => return Err(error),
            };
            if !host::process_is_live(process)?
                || !membership.lines().any(|line| {
                    line.strip_prefix("0::").is_some_and(|path| {
                        path == cgroup
                            || path
                                .strip_prefix(&cgroup)
                                .is_some_and(|suffix| suffix.starts_with('/'))
                    })
                })
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn finish_egress(&self, instance: &Instance, store: &mut impl IntentStore) -> io::Result<()> {
        if matches!(
            instance.spec.egress,
            crate::egress::EgressPolicy::Restricted(_)
        ) {
            let scope = crate::egress::grants::Scope {
                cluster: None,
                node: self.journal.node_id().map_err(io::Error::other)?,
                instance: instance.id,
                attempt: instance.attempt,
            };
            if let Some(source) = &self.remote_egress {
                let proof = self
                    .journal
                    .get(instance.attempt)
                    .map_err(io::Error::other)?
                    .ok_or_else(|| io::Error::other("network cleanup ownership proof missing"))?;
                source.finish(scope, proof)?;
            } else {
                store.finish_egress(scope)?;
            }
        }
        Ok(())
    }

    fn confirm_stopped(
        &mut self,
        instance: &Instance,
        snapshot: &Option<Snapshot>,
    ) -> io::Result<()> {
        if snapshot.is_none()
            && self
                .journal
                .get(instance.attempt)
                .map_err(io::Error::other)?
                .is_some_and(|record| {
                    record.cleanup == CleanupState::Pending && record.supervisor.is_some()
                })
        {
            return Err(io::Error::other(
                "supervisor metadata missing; recorded execution termination remains unconfirmed",
            ));
        }
        if self.live(snapshot)? {
            return Err(io::Error::other("execution is still live"));
        }
        if let Some(snapshot) = snapshot
            && !crate::disk::preparation_terminated(&self.root, instance.id, snapshot)?
        {
            return Err(io::Error::other(
                "application disk writer termination remains unconfirmed",
            ));
        }
        if self.mode == RuntimeMode::DiagnosticUnjailed
            && (snapshot.is_none()
                || snapshot
                    .as_ref()
                    .is_some_and(|s| s.host_boot_id == self.boot && s.creation_uncertain()))
            && self
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .exists()
        {
            return Err(io::Error::other(
                "VMM creation has no authoritative result; termination remains uncertain",
            ));
        }
        if self.mode == RuntimeMode::Jailed {
            let output = Command::new("systemctl")
                .args(["show", "--property=ActiveState", "--value"])
                .arg(instance.attempt.unit_name())
                .output()?;
            let state = String::from_utf8_lossy(&output.stdout);
            if !output.status.success() || !matches!(state.trim(), "inactive" | "failed") {
                return Err(io::Error::other(
                    "systemd has not confirmed the VM service stopped",
                ));
            }
            if Path::new("/sys/fs/cgroup/system.slice")
                .join(instance.attempt.unit_name())
                .exists()
            {
                return Err(io::Error::other("VM cgroup cleanup remains pending"));
            }
        }
        crate::egress::cleanup(
            &self
                .root
                .join("attempts")
                .join(instance.attempt.to_string()),
            instance.attempt,
        )?;
        let config_path = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string())
            .join("supervisor.json");
        match host::read_json::<SupervisorConfig>(&config_path) {
            Ok(config) if config.instance == instance.id && config.attempt == instance.attempt => {
                crate::checkpoint::restore::release_inputs(&self.root, &config)?;
            }
            Ok(_) => {
                return Err(io::Error::other(
                    "checkpoint cleanup changed its attempt owner",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut record = self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
            .unwrap_or_else(|| WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: self.boot.clone(),
                supervisor: snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.supervisor.clone()),
                observed: instance.observed.clone(),
                cleanup: CleanupState::Pending,
            });
        record.cleanup = CleanupState::TerminationConfirmed;
        self.journal.save(&record).map_err(io::Error::other)?;
        Ok(())
    }

    fn stop(&self, instance: &Instance, directory: &Path) -> io::Result<()> {
        if !directory.join("stop.json").exists() {
            host::atomic_json(
                &directory.join("stop.json"),
                &StopIntent {
                    requested_ms: host::unix_millis()?,
                    grace_ms: 1500,
                },
            )?;
        }
        if self.mode == RuntimeMode::Jailed {
            // The service supervisor handles the normal deadline. systemd remains
            // the authority if a supervisor was killed and only its VMM survived.
            let snapshot = match host::read_json::<Snapshot>(&directory.join("status.json")) {
                Ok(snapshot) => Some(snapshot),
                Err(error) if error.kind() == io::ErrorKind::NotFound => None,
                Err(error) => return Err(error),
            };
            if let Some(snapshot) = snapshot
                && !host::process_is_live(&snapshot.supervisor)?
            {
                let status = Command::new("systemctl")
                    .arg("stop")
                    .arg(instance.attempt.unit_name())
                    .status()?;
                if !status.success() {
                    return Err(io::Error::other("systemd could not stop the VM unit"));
                }
            }
        } else if let Ok(snapshot) = host::read_json::<Snapshot>(&directory.join("status.json"))
            && snapshot.host_boot_id == self.boot
            && !host::process_is_live(&snapshot.supervisor)?
            && let VmmState::Running { process } = &snapshot.vmm
        {
            host::terminate_process(process)?;
        }
        Ok(())
    }

    fn reserved_cpus(
        &self,
        all: &[Instance],
        exclude: Option<crate::domain::InstanceId>,
    ) -> io::Result<u64> {
        let local = self.journal.node_id().map_err(io::Error::other)?;
        let mut cpus = 0u64;
        for instance in all {
            if instance.worker.is_some_and(|node| node != local)
                || Some(instance.id) == exclude
                || instance.observed == ObservedState::Removed
            {
                continue;
            }
            if !self.holds_reservation(instance)? {
                continue;
            }
            cpus = cpus.saturating_add(u64::from(instance.spec.resources.vcpus));
        }
        Ok(cpus)
    }

    fn admit_cpus(
        &self,
        resources: &crate::domain::ResourceLimits,
        all: &[Instance],
        exclude: Option<crate::domain::InstanceId>,
    ) -> io::Result<()> {
        let cpus = self
            .reserved_cpus(all, exclude)?
            .saturating_add(u64::from(resources.vcpus));
        if cpus > std::thread::available_parallelism()?.get() as u64 {
            return Err(PendingReason::CpuCapacity.into_io());
        }
        Ok(())
    }

    fn admit(&self, instance: &Instance, all: &[Instance]) -> io::Result<()> {
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        let reserved = self.reservations(all, Some(instance.id))?;
        self.admit_resources(
            &instance.spec,
            reserved,
            if instance.previous_attempt.is_some() {
                0
            } else {
                u64::from(instance.spec.resources.writable_mib)
            },
        )
    }

    pub(crate) fn admit_management(
        &self,
        spec: &InstanceSpec,
        all: &[Instance],
        temporary_mib: u64,
    ) -> io::Result<()> {
        self.admit_resources(spec, self.reservations(all, None)?, temporary_mib)
    }

    pub(crate) fn instance_terminated(&self, instance: &Instance) -> io::Result<bool> {
        Ok(self
            .journal
            .get(instance.attempt)
            .map_err(io::Error::other)?
            .is_some_and(|record| {
                record.instance == instance.id
                    && record.attempt == instance.attempt
                    && record.cleanup != CleanupState::Pending
            }))
    }

    /// Shared preconditions for explicit and policy-driven retained-instance starts.
    pub(crate) fn restart_ready(&self, instance: &Instance) -> io::Result<bool> {
        if !self.instance_terminated(instance)? {
            return Ok(false);
        }
        let disk = self
            .root
            .join("instances")
            .join(instance.id.to_string())
            .join("private.ext4");
        match fs::symlink_metadata(disk) {
            Ok(metadata) if metadata.is_file() => {}
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retained instance disk is not a regular file",
                ));
            }
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    && crate::restart::unallocated_admission(instance) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "retained instance writable disk is missing; refusing to create an empty replacement",
                ));
            }
            Err(error) => return Err(error),
        }
        self.validate(&instance.spec)?;
        Ok(true)
    }

    /// Keep capacity pressure from creating a stream of failed restart attempts.
    pub(crate) fn admit_restart(&self, instance: &Instance, all: &[Instance]) -> io::Result<()> {
        crate::retention::admit_metadata(&self.root)?;
        fault::restart_capacity(&self.root, instance.attempt)?;
        self.admit_cpus(&instance.spec.resources, all, Some(instance.id))?;
        self.admit_resources(
            &instance.spec,
            self.reservations(all, Some(instance.id))?,
            if crate::restart::unallocated_admission(instance) {
                u64::from(instance.spec.resources.writable_mib)
            } else {
                0
            },
        )
    }

    fn admit_resources(
        &self,
        spec: &InstanceSpec,
        reserved: Reservations,
        disk_mib: u64,
    ) -> io::Result<()> {
        self.admit_capacity(spec.reserved_memory_mib()?, reserved, disk_mib)
    }

    pub(crate) fn admit_volume(&self, disk_mib: u64, all: &[Instance]) -> io::Result<()> {
        self.admit_capacity(
            crate::volume_jobs::RESERVATION_MIB,
            self.reservations(all, None)?,
            disk_mib,
        )
    }

    fn admit_capacity(&self, needed: u64, reserved: Reservations, disk_mib: u64) -> io::Result<()> {
        let auxiliary = self
            .auxiliary()
            .ok_or_else(|| PendingReason::ReservationsUnavailable.into_io())?;
        let (total_memory, available_memory) = crate::admission::host_memory()?;
        let shared = reserved + auxiliary;
        let publications = Reservations {
            memory_mib: self.reserved_publication_memory_mib,
            disk_bytes: 0,
        };
        if !(shared + publications).fits_memory(total_memory, needed)
            || !Reservations::default().fits_memory(available_memory, needed)
        {
            return Err(PendingReason::MemoryCapacity.into_io());
        }
        let disk = rustix::fs::statvfs(&self.root)?;
        let available = disk.f_bavail.saturating_mul(disk.f_frsize);
        if !shared.fits_disk(available, disk_mib.saturating_mul(1024 * 1024)) {
            return Err(PendingReason::DiskCapacity.into_io());
        }
        Ok(())
    }

    fn prepare_and_launch(
        &mut self,
        instance: &Instance,
        store: &mut impl IntentStore,
    ) -> io::Result<()> {
        // Resolve before the durable external-spawn authorization. A missing
        // key or value cannot make a never-launched attempt look uncertain.
        let environment = self.launch_environment(instance, store)?;
        let mut validation = crate::secrets::LaunchEnvironment::new(
            environment
                .as_ref()
                .map_or(&instance.spec.env, |environment| environment.expose()),
        );
        if matches!(
            instance.spec.egress,
            crate::egress::EgressPolicy::Restricted(_)
        ) {
            validation.configure_proxy(
                crate::egress::gateway::PROXY_ADDRESS,
                instance.spec.private_network.as_ref(),
            );
        }
        validation.validate_launch(
            &instance.spec.argv,
            &instance.spec.process,
            &instance.startup_workspaces,
        )?;
        drop(validation);
        let directory = self
            .root
            .join("attempts")
            .join(instance.attempt.to_string());
        supervisor::private_directory(&directory)?;
        let private_context = instance
            .spec
            .private_network
            .as_ref()
            .map(|attachment| -> io::Result<_> {
                let network = if self.private_gateway_kind
                    == crate::private_network::GatewayKind::WorkerRelay
                {
                    let networks: Vec<crate::private_network::Network> =
                        host::read_json(&self.root.join("private-networks.json"))?;
                    networks.into_iter().find(|n| n.id == attachment.network)
                } else {
                    self.private_catalog.get(&attachment.network).cloned()
                }
                .ok_or_else(|| io::Error::other("private network catalogue is unavailable"))?;
                network.validate_attachment(attachment)?;
                Ok(crate::private_network::Context {
                    instance: instance.id,
                    attempt: instance.attempt,
                    attachment: attachment.clone(),
                    network,
                    gateway_kind: self.private_gateway_kind,
                    api_socket: self.private_api.clone().ok_or_else(|| {
                        io::Error::other("private gateway control endpoint is unavailable")
                    })?,
                })
            })
            .transpose()?;
        let config = SupervisorConfig {
            restricted_context: if matches!(
                instance.spec.egress,
                crate::egress::EgressPolicy::Restricted(_)
            ) {
                Some(crate::egress::gateway::Context {
                    api_socket: self
                        .remote_egress
                        .as_ref()
                        .map(|source| source.socket())
                        .or_else(|| self.private_api.clone())
                        .ok_or_else(|| {
                            io::Error::other("restricted gateway authority endpoint is unavailable")
                        })?,
                    handle: if let Some(source) = &self.remote_egress {
                        source.launch(instance, store.accepted_command(instance)?)?
                    } else {
                        store.launch_egress_grant(
                            instance,
                            self.journal.node_id().map_err(io::Error::other)?,
                        )?
                    },
                })
            } else {
                None
            },
            template: store.template_source(instance.id)?,
            restore: store.checkpoint_restore_source(instance.id, instance.attempt)?,
            startup_workspaces: instance.startup_workspaces.clone(),
            private_context,
            publisher: instance.publisher,
            require_existing_disk: instance.previous_attempt.is_some(),
            purpose: supervisor::Purpose::Application,
            network: self.network.clone(),
            instance: instance.id,
            attempt: instance.attempt,
            spec: instance.spec.clone(),
            mode: self.mode,
            firecracker: self.paths.firecracker.clone(),
            jailer: self.paths.jailer.clone(),
        };
        let root = supervisor::vm_root(&self.root, &config);
        if root.join("vsock.sock").as_os_str().len() >= 104 {
            return Err(io::Error::other(
                "state directory makes guest socket paths too long",
            ));
        }
        host::atomic_json(&directory.join("supervisor.json"), &config)?;
        let mut intent = File::options()
            .write(true)
            .create_new(true)
            .open(directory.join("launch.intent"))?;
        intent
            .write_all(b"Supervisor must durably claim this attempt before creating its VMM.\n")?;
        intent.sync_all()?;
        File::open(&directory)?.sync_all()?;
        fault::checkpoint(&self.root, "worker_launch_intent", instance.attempt)?;
        self.spawn_supervisor(instance, environment.as_ref())
    }

    fn retry_bootstrap(&mut self, instance: &Instance, store: &impl IntentStore) -> io::Result<()> {
        // The supervisor's lock and durable status claim permit retrying only
        // bootstrap. A claimed attempt is never launched a second time.
        let now = Instant::now();
        if self
            .bootstrap_retries
            .get(&instance.attempt)
            .is_none_or(|last| now.duration_since(*last) >= Duration::from_secs(1))
        {
            self.bootstrap_retries.insert(instance.attempt, now);
            let environment = match if instance.desired == DesiredState::Stopped {
                // stop.json is checked before the supervisor reads launch input.
                // Cleanup must work after the controller has stopped authorizing values.
                Ok(None)
            } else {
                self.launch_environment(instance, store)
            } {
                Ok(environment) => environment,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(()),
                Err(error) => return Err(error),
            };
            self.spawn_supervisor(instance, environment.as_ref())?;
        }
        Ok(())
    }

    fn spawn_supervisor(
        &mut self,
        instance: &Instance,
        environment: Option<&crate::secrets::LaunchEnvironment>,
    ) -> io::Result<()> {
        self.bootstrap_retries
            .insert(instance.attempt, Instant::now());
        self.launch_supervisor_input(
            instance.attempt,
            &instance.spec,
            environment.map(|env| (instance.id, env)),
        )
    }

    pub(crate) fn launch_supervisor(
        &mut self,
        attempt: AttemptId,
        spec: &InstanceSpec,
    ) -> io::Result<()> {
        self.launch_supervisor_input(attempt, spec, None)
    }

    fn launch_supervisor_input(
        &mut self,
        attempt: AttemptId,
        spec: &InstanceSpec,
        environment: Option<(
            crate::domain::InstanceId,
            &crate::secrets::LaunchEnvironment,
        )>,
    ) -> io::Result<()> {
        let mut handoff = None;
        let mut command;
        if self.mode == RuntimeMode::Jailed {
            command = Command::new("systemd-run");
            command
                .args([
                    "--quiet",
                    "--collect",
                    "--service-type=exec",
                    "--property=Restart=no",
                    "--property=KillMode=control-group",
                    "--property=TasksMax=64",
                ])
                .arg(format!("--unit={}", attempt.unit_name()))
                .arg(format!(
                    "--property=MemoryMax={}M",
                    spec.reserved_memory_mib()?
                ))
                .arg(format!(
                    "--property=CPUQuota={}%",
                    u32::from(spec.resources.vcpus) * 100
                ))
                .arg(&self.paths.cell);
        } else {
            command = Command::new(&self.paths.cell);
        }
        command
            .arg("supervise")
            .arg("--state-dir")
            .arg(&self.root)
            .arg("--attempt")
            .arg(attempt.to_string())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if environment.is_some() {
            if self.mode != RuntimeMode::DiagnosticUnjailed {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "managed secret handoff requires a direct supervisor",
                ));
            }
            let (sender, receiver) = std::os::unix::net::UnixStream::pair()?;
            sender.set_write_timeout(Some(Duration::from_secs(2)))?;
            command.stdin(Stdio::from(std::os::fd::OwnedFd::from(receiver)));
            handoff = Some(sender);
        }
        if self.mode == RuntimeMode::Jailed {
            if !command.status()?.success() {
                return Err(io::Error::other("systemd supervisor launch failed"));
            }
        } else {
            self.children.push(command.spawn()?);
        }
        if let (Some(mut handoff), Some((instance, environment))) = (handoff, environment) {
            crate::secrets::send_launch_environment(&mut handoff, instance, attempt, environment)?;
            handoff.shutdown(std::net::Shutdown::Write)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_admission_preserves_attempt_without_allocation_and_allows_cancellation()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, spec, _) = admission_fixture()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        worker.reserve_auxiliary(None);
        for _ in 0..3 {
            let current = store.get(&instance.id.to_string())?;
            worker.reconcile_one(&current, std::slice::from_ref(&current), &mut store)?;
            let pending = store.get(&instance.id.to_string())?;
            assert_eq!(pending.attempt, instance.attempt);
            assert_eq!(
                pending.observed,
                ObservedState::Pending {
                    stage: StartupStage::Admission,
                    reason: Some(PendingReason::ReservationsUnavailable),
                }
            );
            assert!(worker.journal.get(instance.attempt)?.is_none());
            assert!(
                !worker
                    .root
                    .join("attempts")
                    .join(instance.attempt.to_string())
                    .exists()
            );
            assert!(worker.children.is_empty());
        }
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        let current = store.get(&instance.id.to_string())?;
        worker.reconcile_one(&current, std::slice::from_ref(&current), &mut store)?;
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Stopped { outcome: None }
        );
        store.request(instance.id, RequestId::new(), OperationKind::Remove)?;
        let current = store.get(&instance.id.to_string())?;
        worker.reconcile_one(&current, std::slice::from_ref(&current), &mut store)?;
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Removed
        );
        worker.reserve_auxiliary(Some(Reservations::default()));
        let current = store.get(&instance.id.to_string())?;
        worker.reconcile_one(&current, std::slice::from_ref(&current), &mut store)?;
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Removed
        );
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn permanent_admission_failure_is_not_hidden_by_capacity_pressure()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, spec, path) = admission_fixture()?;
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        manifest
            .as_object_mut()
            .ok_or("missing manifest object")?
            .remove("readiness_version");
        fs::write(path, serde_json::to_vec(&manifest)?)?;
        worker.reserve_auxiliary(None);
        worker.reconcile_one(&instance, std::slice::from_ref(&instance), &mut store)?;
        assert!(matches!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        ));
        assert!(worker.journal.get(instance.attempt)?.is_none());
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn pending_diagnostics_change_without_rewinding_preparation_and_survive_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, mut spec, _) = admission_fixture()?;
        spec.secret_environment.insert(
            "TOKEN".into(),
            crate::domain::SecretReference {
                id: uuid::Uuid::new_v4(),
                revision: std::num::NonZeroU64::MIN,
            },
        );
        let path = root.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::AuthorityUnavailable),
            },
        )?;
        worker.reserve_auxiliary(None);
        let current = store.get(&instance.id.to_string())?;
        worker.reconcile_one(&current, std::slice::from_ref(&current), &mut store)?;
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::ReservationsUnavailable),
            }
        );
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        let retained = store.get(&instance.id.to_string())?;
        assert_eq!(retained.attempt, instance.attempt);
        assert_eq!(
            retained.observed,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::ReservationsUnavailable),
            }
        );
        worker.reserve_auxiliary(Some(Reservations::default()));
        worker.reconcile_one(&retained, std::slice::from_ref(&retained), &mut store)?;
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::SecretDeliveryUnavailable),
            }
        );
        assert!(
            !worker
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .exists()
        );
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn startup_rejection_category_survives_operation_completion_and_controller_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, _worker, spec, _) = admission_fixture()?;
        let path = root.path().join("classified.db");
        let mut store = ControllerStore::open(&path)?;
        let creation = store.create(RequestId::new(), spec)?;
        let instance = &creation.instance;
        let code = crate::error::Category::PermissionDenied;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Failed {
                stage: StartupStage::Preparation,
                reason: "sanitized rejection".into(),
                code: Some(code),
            },
        )?;
        drop(store);
        let store = ControllerStore::open(&path)?;
        assert!(matches!(store.operation(creation.operation.id)?.state,
            crate::domain::OperationState::Failed { code: Some(retained), .. } if retained == code));
        let retained = store.get(&instance.id.to_string())?;
        assert!(matches!(crate::job::known(&retained),
            Some(crate::job::Outcome::Failed { code: Some(retained), .. }) if retained == code));
        assert!(
            matches!(store.attempts(&instance.id.to_string())?[0].observed,
            ObservedState::Failed { code: Some(retained), .. } if retained == code)
        );
        Ok(())
    }

    #[test]
    fn test_unadmitted_local_intents_do_not_block_each_other_and_claims_survive_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, mut spec, _) = admission_fixture()?;
        spec.secret_environment.insert(
            "TOKEN".into(),
            crate::domain::SecretReference {
                id: uuid::Uuid::new_v4(),
                revision: std::num::NonZeroU64::MIN,
            },
        );
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        spec.name = "queued-first".into();
        let first = store.create(RequestId::new(), spec.clone())?.instance;
        spec.name = "queued-second".into();
        let second = store.create(RequestId::new(), spec)?.instance;
        let queued = [first.clone(), second.clone()];
        assert_eq!(worker.reservations(&queued, None)?, Reservations::default());
        worker.reserve_auxiliary(Some(Reservations {
            memory_mib: crate::admission::host_memory()?.0,
            disk_bytes: 0,
        }));
        for instance in &queued {
            worker.reconcile_one(instance, &queued, &mut store)?;
            assert!(worker.journal.get(instance.attempt)?.is_none());
        }
        worker.reserve_auxiliary(Some(Reservations::default()));
        worker.reconcile_one(&first, &queued, &mut store)?;
        let retained = store.get(&first.id.to_string())?;
        assert_eq!(retained.attempt, first.attempt);
        assert!(matches!(
            retained.observed,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::SecretDeliveryUnavailable)
            }
        ));
        assert_eq!(
            worker.reservations(&queued, None)?.memory_mib,
            first.spec.reserved_memory_mib()?
        );
        let paths = worker.paths.clone();
        let state = worker.root.clone();
        drop(worker);
        let worker = Worker::open(state, RuntimeMode::DiagnosticUnjailed, paths)?;
        assert_eq!(
            worker.reservations(&queued, None)?.memory_mib,
            first.spec.reserved_memory_mib()?
        );
        assert!(worker.journal.get(second.attempt)?.is_none());
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn test_unallocated_admission_failure_releases_capacity_but_launch_evidence_stays_reserved()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, mut worker, mut spec, metadata) = admission_fixture()?;
        spec.name = "invalid-readiness".into();
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&metadata)?)?;
        manifest
            .as_object_mut()
            .ok_or("invalid manifest")?
            .remove("readiness_version");
        fs::write(metadata, serde_json::to_vec(&manifest)?)?;
        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        worker.reconcile_one(&instance, std::slice::from_ref(&instance), &mut store)?;
        let failed = store.get(&instance.id.to_string())?;
        assert!(matches!(
            failed.observed,
            ObservedState::Failed {
                stage: StartupStage::Admission,
                ..
            }
        ));
        assert!(worker.journal.get(failed.attempt)?.is_none());
        assert_eq!(
            worker.reservations(std::slice::from_ref(&failed), None)?,
            Reservations::default()
        );
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&failed), None)?,
            0
        );
        let directory = worker
            .root
            .join("attempts")
            .join(failed.attempt.to_string());
        supervisor::private_directory(&directory)?;
        fs::write(
            directory.join("launch.intent"),
            "uncertain process creation",
        )?;
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&failed), None)?,
            u64::from(failed.spec.resources.vcpus)
        );
        assert_eq!(
            worker
                .reservations(std::slice::from_ref(&failed), None)?
                .memory_mib,
            failed.spec.reserved_memory_mib()?
        );
        Ok(())
    }

    #[test]
    fn test_local_cpu_claims_block_new_starts_until_confirmed_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, mut worker, mut spec, _) = admission_fixture()?;
        spec.name = "cpu-candidate".into();
        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        let candidate = store.create(RequestId::new(), spec)?.instance;
        let count = std::thread::available_parallelism()?.get() / 32 + 1;
        let mut all = vec![candidate.clone()];
        for _ in 0..count {
            let mut owner = candidate.clone();
            owner.id = crate::domain::InstanceId::new();
            owner.attempt = AttemptId::new();
            owner.spec.resources.vcpus = 32;
            all.push(owner);
        }
        worker.admit(&candidate, &all)?;
        for owner in &all[1..] {
            worker.reserve_attempt(owner)?;
        }
        let error = worker
            .admit(&candidate, &all)
            .err()
            .ok_or("local CPU overcommit admitted")?;
        assert_eq!(
            PendingReason::from_io(&error),
            Some(PendingReason::CpuCapacity)
        );
        for owner in &mut all[1..] {
            owner.observed = ObservedState::Stopped { outcome: None };
        }
        assert!(
            worker.admit(&candidate, &all).is_err(),
            "an observation released an unproven execution"
        );
        for owner in &all[1..] {
            let mut record = worker
                .journal
                .get(owner.attempt)?
                .ok_or("missing resource claim")?;
            record.cleanup = CleanupState::TerminationConfirmed;
            worker.journal.save(&record)?;
            assert!(
                worker.reserve_attempt(owner).is_err(),
                "terminated claim resurrected"
            );
        }
        worker.admit(&candidate, &all)?;
        Ok(())
    }

    #[test]
    fn worker_capacity_refusals_are_retryable() -> Result<(), Box<dyn std::error::Error>> {
        let (_root, mut worker, mut spec, _) = admission_fixture()?;
        worker.reserve_auxiliary(None);
        let error = worker
            .admit_capacity(0, Reservations::default(), 0)
            .err()
            .ok_or("unknown reservations admitted")?;
        assert_eq!(
            PendingReason::from_io(&error),
            Some(PendingReason::ReservationsUnavailable)
        );
        assert_eq!(
            worker
                .admit_capacity(0, Reservations::default(), 0)
                .err()
                .map(|e| e.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        worker.reserve_auxiliary(Some(Reservations::default()));
        let full = Reservations {
            memory_mib: crate::admission::host_memory()?.0 + 1,
            disk_bytes: 0,
        };
        let error = worker
            .admit_capacity(0, full, 0)
            .err()
            .ok_or("memory overcommit admitted")?;
        assert_eq!(
            PendingReason::from_io(&error),
            Some(PendingReason::MemoryCapacity)
        );
        assert_eq!(
            worker.admit_capacity(0, full, 0).err().map(|e| e.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        assert_eq!(
            worker
                .admit_capacity(0, Reservations::default(), u64::MAX)
                .err()
                .map(|e| e.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        let error = worker
            .admit_capacity(0, Reservations::default(), u64::MAX)
            .err()
            .ok_or("disk overcommit admitted")?;
        assert_eq!(
            PendingReason::from_io(&error),
            Some(PendingReason::DiskCapacity)
        );
        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        spec.name = "capacity".into();
        let mut instance = store.create(RequestId::new(), spec)?.instance;
        instance.worker = Some(worker.journal.node_id()?);
        instance.spec.resources.vcpus = 32;
        let count = std::thread::available_parallelism()?.get() / 32 + 1;
        let all: Vec<_> = (0..count)
            .map(|_| {
                let mut allocation = instance.clone();
                allocation.id = crate::domain::InstanceId::new();
                allocation.attempt = AttemptId::new();
                allocation
            })
            .collect();
        for allocation in &all {
            worker.reserve_attempt(allocation)?;
        }
        assert_eq!(
            worker.admit(&instance, &all).err().map(|e| e.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        let error = worker
            .admit(&instance, &all)
            .err()
            .ok_or("CPU overcommit admitted")?;
        assert_eq!(
            PendingReason::from_io(&error),
            Some(PendingReason::CpuCapacity)
        );
        Ok(())
    }

    #[test]
    fn test_peer_profile_admission_is_atomic_with_local_promises_and_survives_reopen()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::collections::BTreeSet;
        let (_root, mut worker, _spec, _path) = admission_fixture()?;
        let store = ControllerStore::open(&worker.root.join("controller.db"))?;
        let all = store.list()?;
        let mut full = all.clone();
        let total = crate::admission::host_memory()?.0;
        full[0].spec.resources.memory_mib = u32::try_from(total.saturating_sub(640))?;
        let mut config = cell_p2p::Config {
            network: "controller-memory".into(),
            listen: vec!["/ip4/127.0.0.1/tcp/0".parse()?],
            advertise: vec![],
            peers: vec![],
            protocols: BTreeSet::new(),
            management: Some(cell_p2p::Management {
                priority_protocols: BTreeSet::new(),
                domain: "auto".into(),
                protocols: BTreeSet::from([
                    crate::cluster::peers::CONTROL_PROTOCOL.into(),
                    crate::cluster::peers::BULK_PROTOCOL.into(),
                ]),
            }),
            topics: BTreeSet::new(),
            relays: vec![],
            relay_server: None,
            limits: cell_p2p::Limits::default(),
        };
        assert_eq!(
            worker
                .configure_peer_profile(&config, &full)
                .err()
                .map(|error| error.kind()),
            Some(io::ErrorKind::WouldBlock)
        );
        assert_eq!(worker.peer_network, None);
        assert!(!worker.root.join("peer").exists());
        worker.configure_peer_profile(&config, &all)?;
        let expected = config.memory_reservation()?;
        let retained = fs::read(worker.root.join("peer/config.json"))?;
        worker.configure_peer_profile(&config, &all)?;
        config.limits.connections += 1;
        assert!(worker.configure_peer_profile(&config, &all).is_err());
        assert_eq!(worker.peer_network, Some(expected));
        assert_eq!(fs::read(worker.root.join("peer/config.json"))?, retained);
        let root = worker.root.clone();
        let paths = worker.paths.clone();
        drop(worker);
        let reopened = Worker::open(root, RuntimeMode::DiagnosticUnjailed, paths)?;
        assert_eq!(reopened.inspect_node()?.peer_network, Some(expected));
        assert_eq!(
            reopened
                .auxiliary()
                .ok_or("missing shared reservations")?
                .memory_mib,
            expected.memory_mib
        );
        Ok(())
    }

    #[test]
    fn test_peer_networking_is_charged_to_local_admission_and_reported_as_a_host_reservation()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, mut worker, _spec, _path) = admission_fixture()?;
        let total = crate::admission::host_memory()?.0;
        let full = Reservations {
            memory_mib: total.saturating_sub(512),
            disk_bytes: 0,
        };
        worker.admit_capacity(0, full, 0)?;
        let reservation = cell_p2p::MemoryReservation {
            version: cell_p2p::MEMORY_RESERVATION_VERSION,
            memory_mib: 64,
        };
        worker.reserve_peer_network(Some(reservation))?;
        assert!(worker.admit_capacity(0, full, 0).is_err());
        assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
        assert_eq!(
            worker.auxiliary().ok_or("missing reservation")?.memory_mib,
            64
        );
        let invalid = cell_p2p::MemoryReservation {
            version: 0,
            ..reservation
        };
        assert!(worker.reserve_peer_network(Some(invalid)).is_err());
        assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
        worker.reserve_peer_network(None)?;
        worker.admit_capacity(0, full, 0)?;
        assert_eq!(worker.inspect_node()?.peer_network, None);
        Ok(())
    }

    #[test]
    fn unavailable_key_preserves_preparation_attempt_and_allows_stop_without_spawning()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, mut spec, _path) = admission_fixture()?;
        spec.secret_environment.insert(
            "TOKEN".into(),
            crate::domain::SecretReference {
                id: uuid::Uuid::new_v4(),
                revision: std::num::NonZeroU64::MIN,
            },
        );
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        worker.reconcile_one(&instance, std::slice::from_ref(&instance), &mut store)?;
        let pending = store.get(&instance.id.to_string())?;
        assert!(matches!(
            pending.observed,
            ObservedState::Pending {
                stage: StartupStage::Preparation,
                reason: Some(PendingReason::SecretDeliveryUnavailable),
            }
        ));
        assert_eq!(pending.attempt, instance.attempt);
        assert!(
            !worker
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("launch.intent")
                .exists()
        );
        assert!(worker.children.is_empty());
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        let stopped = store.get(&instance.id.to_string())?;
        worker.reconcile_one(&stopped, std::slice::from_ref(&stopped), &mut store)?;
        assert!(matches!(
            store.get(&instance.id.to_string())?.observed,
            ObservedState::Stopped { .. }
        ));
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn stopped_unclaimed_secret_attempt_can_bootstrap_cleanup_without_a_key()
    -> Result<(), Box<dyn std::error::Error>> {
        let (root, mut worker, mut spec, _path) = admission_fixture()?;
        spec.secret_environment.insert(
            "TOKEN".into(),
            crate::domain::SecretReference {
                id: uuid::Uuid::new_v4(),
                revision: std::num::NonZeroU64::MIN,
            },
        );
        let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
        let instance = store.create(RequestId::new(), spec)?.instance;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        let instance = store.get(&instance.id.to_string())?;
        // The stub records that cleanup process creation was reached. Resolving
        // this unconfigured secret first would fail before any child was spawned.
        use std::os::unix::fs::PermissionsExt;
        worker.paths.cell = root.path().join("cleanup-probe");
        fs::write(&worker.paths.cell, "#!/bin/sh\nexit 0\n")?;
        fs::set_permissions(&worker.paths.cell, fs::Permissions::from_mode(0o700))?;
        worker.retry_bootstrap(&instance, &store)?;
        assert_eq!(worker.children.len(), 1);
        assert!(worker.children[0].wait()?.success());
        Ok(())
    }
    use crate::domain::{OperationKind, ProcessIdentity, RequestId, ResourceLimits};

    fn admission_fixture()
    -> Result<(tempfile::TempDir, Worker, InstanceSpec, PathBuf), Box<dyn std::error::Error>> {
        let (root, worker, instance, _) = uncreated_attempt(crate::egress::EgressPolicy::None)?;
        let mut spec = instance.spec;
        spec.image = "a".repeat(64);
        spec.process.readiness = Some(serde_json::from_value(serde_json::json!({
            "kind":"http", "port":8080, "path":"/ready", "interval_ms":100,
            "timeout_ms":100, "success_threshold":1, "failure_threshold":1
        }))?);
        let path = worker
            .root
            .join("images")
            .join(&spec.image)
            .join("prepared.json");
        fs::create_dir_all(path.parent().ok_or("missing manifest directory")?)?;
        let artifact =
            serde_json::json!({"path":"unopened.ext4", "sha256":"0".repeat(64), "size_bytes":1});
        let manifest = serde_json::json!({
            "schema_version":2, "architecture":"x86_64", "firecracker_version":"1.17.0",
            "guest_protocol_version":cell_protocol::VERSION,
            "readiness_version":cell_protocol::readiness::VERSION,
            "volume_mount_version":cell_protocol::volume::VERSION,
            "kernel":artifact,"runtime":artifact,"application":artifact,
            "argv":["/app"],"env":{},"process":cell_protocol::ProcessSettings::default()
        });
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        Ok((root, worker, spec, path))
    }

    #[test]
    fn readiness_admission_reads_only_metadata_while_boot_loader_still_rejects_missing_artifacts()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, worker, spec, path) = admission_fixture()?;
        worker.validate(&spec)?;
        assert!(matches!(
            image::PreparedImage::load(&path),
            Err(image::ImageError::Io { .. })
        ));
        Ok(())
    }

    #[test]
    fn missing_readiness_capability_still_fails_admission_without_artifact_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, worker, spec, path) = admission_fixture()?;
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        manifest
            .as_object_mut()
            .ok_or("manifest is not an object")?
            .remove("readiness_version");
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        assert!(
            worker
                .validate(&spec)
                .err()
                .ok_or("accepted unsupported readiness")?
                .to_string()
                .contains("does not support monitored readiness")
        );
        Ok(())
    }

    #[test]
    fn missing_volume_capability_still_fails_admission_without_artifact_reads()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_root, worker, mut spec, path) = admission_fixture()?;
        let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
        manifest
            .as_object_mut()
            .ok_or("manifest is not an object")?
            .remove("volume_mount_version");
        fs::write(&path, serde_json::to_vec(&manifest)?)?;
        spec.mounts.push(crate::volume::Mount {
            volume: crate::domain::VolumeId::new(),
            target: "/data".into(),
            read_only: false,
        });
        assert!(
            worker
                .validate(&spec)
                .err()
                .ok_or("accepted unsupported volume")?
                .to_string()
                .contains("does not support local volumes")
        );
        Ok(())
    }

    struct TestProcess(Child);

    impl Drop for TestProcess {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn uncreated_attempt(
        egress: crate::egress::EgressPolicy,
    ) -> Result<(tempfile::TempDir, Worker, Instance, Snapshot), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        let worker = Worker::open(
            root.clone(),
            RuntimeMode::DiagnosticUnjailed,
            DriverPaths {
                cell: "/unused/cell".into(),
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            },
        )?;
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        let instance = store
            .create(
                RequestId::new(),
                InstanceSpec {
                    workspaces: Vec::new(),
                    private_network: None,
                    secret_environment: Default::default(),
                    restart: Default::default(),
                    auto_remove: false,
                    mounts: Vec::new(),
                    egress,
                    published_ports: Vec::new(),
                    name: "pre-spawn".into(),
                    image: "unused".into(),
                    argv: vec!["/app".into()],
                    env: Default::default(),
                    process: Default::default(),
                    resources: Default::default(),
                },
            )?
            .instance;
        let directory = root.join("attempts").join(instance.attempt.to_string());
        supervisor::private_directory(&directory)?;
        fs::write(directory.join("launch.intent"), "supervisor was requested")?;
        let snapshot = Snapshot {
            schema_version: supervisor::SNAPSHOT_VERSION,
            attempt: instance.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: ProcessIdentity {
                pid: std::process::id(),
                start_ticks: 0,
            },
            vmm: VmmState::NotStarted,
            disk_claims: supervisor::DiskClaimState::Unclaimed,
            observed: ObservedState::Pending {
                stage: StartupStage::Boot,
                reason: None,
            },
        };
        Ok((temporary, worker, instance, snapshot))
    }

    #[test]
    fn network_memory_is_reserved_until_termination_proof_and_stays_released()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, instance, mut snapshot) =
            uncreated_attempt(crate::egress::EgressPolicy::Public)?;
        let mut isolated_spec = instance.spec.clone();
        isolated_spec.egress = crate::egress::EgressPolicy::None;
        let isolated = isolated_spec.reserved_memory_mib()?;
        let public = instance.spec.reserved_memory_mib()?;
        assert_eq!(public - isolated, 768);
        let mut private = isolated_spec.clone();
        private.private_network = Some(crate::private_network::Attachment {
            network: crate::domain::NetworkId::new(),
            provide: vec![],
            allow: vec![],
        });
        assert_eq!(private.reserved_memory_mib()? - isolated, 832);
        private.egress = crate::egress::EgressPolicy::Public;
        assert_eq!(private.reserved_memory_mib()? - public, 64);

        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
        snapshot.supervisor = host::process_identity(process.0.id())?;
        snapshot.vmm = VmmState::Running {
            process: snapshot.supervisor.clone(),
        };
        snapshot.observed = ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        };
        let path = worker
            .root
            .join("attempts")
            .join(instance.attempt.to_string())
            .join("status.json");
        host::atomic_json(&path, &snapshot)?;
        worker.reconcile(&mut store)?;
        // An application exit does not prove its VMM or DNS workers have ended.
        assert_eq!(
            worker
                .reservations(std::slice::from_ref(&instance), None)?
                .memory_mib,
            public
        );
        process.0.kill()?;
        process.0.wait()?;
        snapshot.vmm = VmmState::Exited { code: Some(0) };
        host::atomic_json(&path, &snapshot)?;
        worker.reconcile(&mut store)?;
        assert_eq!(
            worker
                .reservations(std::slice::from_ref(&instance), None)?
                .memory_mib,
            0
        );
        worker.reconcile(&mut store)?;
        assert_eq!(
            worker
                .reservations(std::slice::from_ref(&instance), None)?
                .memory_mib,
            0
        );
        assert_eq!(
            worker
                .journal
                .get(instance.attempt)?
                .map(|record| record.cleanup),
            Some(CleanupState::TerminationConfirmed)
        );
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            snapshot.observed
        );
        Ok(())
    }

    #[test]
    fn unknown_outcome_releases_resources_only_after_actual_termination_proof()
    -> Result<(), Box<dyn std::error::Error>> {
        for vmm in [
            None,
            Some(VmmState::Starting),
            Some(VmmState::Running {
                process: host::process_identity(std::process::id())?,
            }),
            Some(VmmState::Exited { code: None }),
        ] {
            let (_files, mut worker, instance, mut snapshot) =
                uncreated_attempt(crate::egress::EgressPolicy::Public)?;
            let terminated = matches!(vmm, Some(VmmState::Exited { .. }));
            snapshot.observed = ObservedState::Unknown {
                reason: "network owner interrupted application execution".into(),
            };
            let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
            store.observe(instance.id, instance.attempt, snapshot.observed.clone())?;
            let directory = worker
                .root
                .join("attempts")
                .join(instance.attempt.to_string());
            if let Some(vmm) = vmm {
                if matches!(vmm, VmmState::Running { .. }) {
                    snapshot.supervisor = host::process_identity(std::process::id())?;
                }
                snapshot.vmm = vmm;
                host::atomic_json(&directory.join("status.json"), &snapshot)?;
            } else {
                // Missing metadata is not evidence that a previously admitted
                // execution stopped, even if its launch intent also vanished.
                fs::remove_file(directory.join("launch.intent"))?;
                worker.journal.save(&WorkerRecord {
                    instance: instance.id,
                    attempt: instance.attempt,
                    host_boot_id: worker.boot.clone(),
                    supervisor: Some(snapshot.supervisor.clone()),
                    observed: snapshot.observed.clone(),
                    cleanup: CleanupState::Pending,
                })?;
            }
            worker.reconcile(&mut store)?;
            let retained = store.get(&instance.id.to_string())?;
            assert!(matches!(retained.observed, ObservedState::Unknown { .. }));
            let record = worker
                .journal
                .get(instance.attempt)?
                .ok_or("missing owner")?;
            assert_eq!(
                record.cleanup,
                if terminated {
                    CleanupState::TerminationConfirmed
                } else {
                    CleanupState::Pending
                }
            );
            assert_eq!(
                worker
                    .reservations(std::slice::from_ref(&retained), None)?
                    .memory_mib,
                if terminated {
                    0
                } else {
                    retained.spec.reserved_memory_mib()?
                }
            );
            assert_eq!(retained.attempt, instance.attempt);
            assert!(worker.children.is_empty());
            if terminated {
                assert_eq!(retained.observed, snapshot.observed);
                worker.reconcile(&mut store)?;
                assert_eq!(
                    store.get(&instance.id.to_string())?.observed,
                    snapshot.observed
                );
            }
        }
        Ok(())
    }

    #[test]
    fn dead_supervisor_stops_its_orphaned_vmm_without_changing_application_outcome()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, instance, mut snapshot) =
            uncreated_attempt(crate::egress::EgressPolicy::Public)?;
        let mut child = TestProcess(Command::new("sleep").arg("30").spawn()?);
        snapshot.vmm = VmmState::Running {
            process: host::process_identity(child.0.id())?,
        };
        snapshot.observed = ObservedState::Running {
            application_ready: true,
            readiness: None,
        };
        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        store.observe(instance.id, instance.attempt, snapshot.observed.clone())?;
        let directory = worker
            .root
            .join("attempts")
            .join(instance.attempt.to_string());
        host::atomic_json(&directory.join("status.json"), &snapshot)?;
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            worker.reconcile(&mut store)?;
            if child.0.try_wait()?.is_some() && worker.instance_terminated(&instance)? {
                break;
            }
            if Instant::now() >= deadline {
                return Err("orphaned VMM termination was not confirmed".into());
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let retained = store.get(&instance.id.to_string())?;
        assert!(matches!(retained.observed, ObservedState::Unknown { .. }));
        assert_eq!(retained.desired, DesiredState::Running);
        assert_eq!(retained.attempt, instance.attempt);
        assert!(directory.join("stop.json").exists());
        assert_eq!(
            worker
                .reservations(std::slice::from_ref(&retained), None)?
                .memory_mib,
            0
        );
        assert!(worker.children.is_empty());
        Ok(())
    }

    #[test]
    fn test_group_cpu_reservation_requires_current_attempt_termination_proof()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, mut instance, _snapshot) =
            uncreated_attempt(crate::egress::EgressPolicy::None)?;
        instance.worker = Some(worker.journal.node_id()?);
        instance.job_group = Some(crate::domain::JobGroupId::new());
        instance.observed = ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        };
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&instance), None)?,
            u64::from(instance.spec.resources.vcpus)
        );
        let mut record = WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: None,
            observed: instance.observed.clone(),
            cleanup: CleanupState::Pending,
        };
        worker.journal.save(&record)?;
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&instance), None)?,
            u64::from(instance.spec.resources.vcpus)
        );
        record.cleanup = CleanupState::TerminationConfirmed;
        worker.journal.save(&record)?;
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&instance), None)?,
            0
        );
        instance.job_group = None;
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&instance), None)?,
            0
        );
        instance.job_group = Some(crate::domain::JobGroupId::new());
        instance.attempt = AttemptId::new();
        assert_eq!(
            worker.reserved_cpus(std::slice::from_ref(&instance), None)?,
            u64::from(instance.spec.resources.vcpus)
        );
        Ok(())
    }

    #[test]
    fn snapshot_two_proves_no_vmm_was_created_before_starting()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, instance, snapshot) = uncreated_attempt(Default::default())?;
        worker.confirm_stopped(&instance, &Some(snapshot))?;
        Ok(())
    }

    #[test]
    fn starting_without_a_child_identity_retains_uncertain_execution()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(Default::default())?;
        snapshot.vmm = VmmState::Starting;
        assert!(worker.confirm_stopped(&instance, &Some(snapshot)).is_err());
        Ok(())
    }

    #[test]
    fn lost_supervisor_does_not_erase_a_confirmed_exit_from_the_worker_journal()
    -> Result<(), Box<dyn std::error::Error>> {
        let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(Default::default())?;
        snapshot.vmm = VmmState::Running {
            process: snapshot.supervisor.clone(),
        };
        snapshot.observed = ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(7)),
        };
        host::atomic_json(
            &worker
                .root
                .join("attempts")
                .join(instance.attempt.to_string())
                .join("status.json"),
            &snapshot,
        )?;
        let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
        store.observe(instance.id, instance.attempt, snapshot.observed.clone())?;
        worker.reconcile(&mut store)?;
        assert_eq!(
            worker
                .journal
                .get(instance.attempt)?
                .ok_or("missing worker record")?
                .observed,
            snapshot.observed
        );
        assert_eq!(
            store.get(&instance.id.to_string())?.observed,
            snapshot.observed
        );
        Ok(())
    }

    #[test]
    fn missing_supervisor_metadata_keeps_stop_and_removal_ownership()
    -> Result<(), Box<dyn std::error::Error>> {
        for action in [OperationKind::Stop, OperationKind::Remove] {
            let (_files, mut worker, instance, _snapshot) =
                uncreated_attempt(crate::egress::EgressPolicy::None)?;
            let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
            let mut store = ControllerStore::open(&worker.root.join("controller.db"))?;
            let directory = worker
                .root
                .join("attempts")
                .join(instance.attempt.to_string());
            fs::remove_file(directory.join("launch.intent"))?;
            let private = worker.root.join("instances").join(instance.id.to_string());
            supervisor::private_directory(&private)?;
            fs::write(private.join("private.ext4"), "retain execution data")?;
            worker.journal.save(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: worker.boot.clone(),
                supervisor: Some(host::process_identity(process.0.id())?),
                observed: ObservedState::Unknown {
                    reason: "supervisor metadata disappeared".into(),
                },
                cleanup: CleanupState::Pending,
            })?;
            if action == OperationKind::Remove {
                store.observe(
                    instance.id,
                    instance.attempt,
                    ObservedState::Stopped { outcome: None },
                )?;
            }
            store.request(instance.id, RequestId::new(), action)?;
            for supervisor_live in [true, false] {
                if !supervisor_live {
                    process.0.kill()?;
                    process.0.wait()?;
                }
                worker.reconcile(&mut store)?;
                assert_eq!(
                    worker
                        .journal
                        .get(instance.attempt)?
                        .ok_or("missing owner")?
                        .cleanup,
                    CleanupState::Pending
                );
                assert_eq!(
                    fs::read_to_string(private.join("private.ext4"))?,
                    "retain execution data"
                );
                assert_ne!(
                    store.get(&instance.id.to_string())?.observed,
                    ObservedState::Removed
                );
            }
        }
        Ok(())
    }

    #[test]
    fn interrupted_cleanup_uses_durable_proof_after_supervisor_metadata_is_gone()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        let paths = || DriverPaths {
            cell: PathBuf::from("/unused/cell"),
            firecracker: PathBuf::from("/unused/firecracker"),
            jailer: PathBuf::from("/unused/jailer"),
        };
        let mut worker = Worker::open(root.clone(), RuntimeMode::DiagnosticUnjailed, paths())?;
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        let instance = store
            .create(
                RequestId::new(),
                InstanceSpec {
                    workspaces: Vec::new(),
                    private_network: None,
                    secret_environment: Default::default(),
                    restart: Default::default(),
                    auto_remove: false,
                    mounts: Vec::new(),
                    egress: Default::default(),
                    published_ports: Vec::new(),
                    name: "cleanup".to_owned(),
                    image: "unused".to_owned(),
                    argv: vec!["/app/hello".to_owned()],
                    env: Default::default(),
                    process: Default::default(),
                    resources: ResourceLimits::default(),
                },
            )?
            .instance;
        store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        store.request(instance.id, RequestId::new(), OperationKind::Remove)?;
        let directory = root.join("attempts").join(instance.attempt.to_string());
        supervisor::private_directory(&directory)?;
        fs::write(
            directory.join("launch.intent"),
            "supervisor metadata was removed first",
        )?;
        let private = root.join("instances").join(instance.id.to_string());
        supervisor::private_directory(&private)?;
        fs::write(private.join("private.ext4"), "retained data")?;
        let unrelated = root.join("instances/unrelated");
        fs::write(&unrelated, "preserve")?;
        // No proof means an uncertain launch must retain its storage.
        worker.reconcile(&mut store)?;
        assert!(private.exists());
        assert_eq!(store.list()?.len(), 1);
        worker.journal.save(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        })?;
        drop(worker);
        let mut reopened = Worker::open(root.clone(), RuntimeMode::DiagnosticUnjailed, paths())?;
        reopened.reconcile(&mut store)?;
        assert!(store.list()?.is_empty());
        assert!(!directory.exists());
        assert!(!private.exists());
        assert_eq!(fs::read_to_string(unrelated)?, "preserve");
        assert_eq!(
            reopened.journal.get(instance.attempt)?.map(|r| r.cleanup),
            Some(CleanupState::ResourcesRemoved)
        );
        Ok(())
    }

    #[test]
    fn workload_completion_cannot_hide_previous_attempts_from_removal_and_restart_checks()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        let paths = DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        };
        let mut worker = Worker::open(root.clone(), RuntimeMode::DiagnosticUnjailed, paths)?;
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        let spec: InstanceSpec = serde_json::from_value(
            serde_json::json!({"name":"completed","image":"a".repeat(64),"argv":["/app"],"env":{},"resources":ResourceLimits::default()}),
        )?;
        let first = store.create(RequestId::new(), spec)?.instance;
        store.observe(
            first.id,
            first.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(0)),
            },
        )?;
        store.request(first.id, RequestId::new(), OperationKind::Start)?;
        let last = store.get("completed")?;
        store.observe(
            last.id,
            last.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(0)),
            },
        )?;
        for attempt in [first.attempt, last.attempt] {
            let directory = root.join("attempts").join(attempt.to_string());
            supervisor::private_directory(&directory)?;
            fs::write(directory.join("retained"), "owned attempt")?;
            worker.journal.save(&WorkerRecord {
                instance: first.id,
                attempt,
                host_boot_id: worker.boot.clone(),
                supervisor: None,
                observed: ObservedState::Stopped { outcome: None },
                cleanup: CleanupState::TerminationConfirmed,
            })?;
        }
        store.capture_service_completion(
            last.id,
            last.attempt,
            &Default::default(),
            &Default::default(),
        )?;
        assert_eq!(store.attempts("completed")?.len(), 1);
        assert_eq!(store.execution_attempts(first.id)?.len(), 2);
        store.request(last.id, RequestId::new(), OperationKind::Remove)?;
        worker.reconcile(&mut store)?;
        assert_eq!(
            store.get(&first.id.to_string())?.observed,
            ObservedState::Removed
        );
        for attempt in [first.attempt, last.attempt] {
            assert!(!root.join("attempts").join(attempt.to_string()).exists());
            assert_eq!(
                worker
                    .journal
                    .get(attempt)?
                    .ok_or("missing cleanup proof")?
                    .cleanup,
                CleanupState::ResourcesRemoved
            );
        }
        crate::recovery::check_worker_history(&root)?;
        Ok(())
    }

    #[test]
    fn missing_spawn_result_cannot_confirm_diagnostic_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        let temporary = tempfile::tempdir()?;
        let root = temporary.path().join("owned");
        let mut worker = Worker::open(
            root.clone(),
            RuntimeMode::DiagnosticUnjailed,
            DriverPaths {
                cell: PathBuf::from("/unused/cell"),
                firecracker: PathBuf::from("/unused/firecracker"),
                jailer: PathBuf::from("/unused/jailer"),
            },
        )?;
        let mut store = ControllerStore::open(&root.join("controller.db"))?;
        let instance = store
            .create(
                RequestId::new(),
                InstanceSpec {
                    workspaces: Vec::new(),
                    private_network: None,
                    secret_environment: Default::default(),
                    restart: Default::default(),
                    auto_remove: false,
                    mounts: Vec::new(),
                    egress: Default::default(),
                    published_ports: Vec::new(),
                    name: "uncertain".to_owned(),
                    image: "unused".to_owned(),
                    argv: vec!["/app/hello".to_owned()],
                    env: Default::default(),
                    process: Default::default(),
                    resources: ResourceLimits::default(),
                },
            )?
            .instance;
        let directory = root.join("attempts").join(instance.attempt.to_string());
        supervisor::private_directory(&directory)?;
        fs::write(directory.join("launch.intent"), "launch")?;
        let snapshot = Snapshot {
            schema_version: 1,
            attempt: instance.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: ProcessIdentity {
                pid: std::process::id(),
                start_ticks: 0,
            },
            vmm: VmmState::NotStarted,
            disk_claims: supervisor::DiskClaimState::Legacy,
            observed: ObservedState::Pending {
                stage: StartupStage::Boot,
                reason: None,
            },
        };
        assert!(worker.confirm_stopped(&instance, &Some(snapshot)).is_err());
        Ok(())
    }
}
