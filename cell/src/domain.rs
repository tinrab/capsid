//! Execution identities and lifecycle states independent of transport and runtime.

use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt, io,
    num::{NonZeroU16, NonZeroU64},
    str::FromStr,
};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    egress::EgressPolicy,
    error::Category,
    ledger::{self, Binding},
    ports::{self, PublishedPort},
    private_network::Attachment,
    restart::{Control, Policy},
    workspace::{Access, Mount, MountRequest},
};
use cell_protocol::ExitOutcome;

/// An immutable encrypted value selected independently of a mutable secret name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretReference {
    /// Persistent random secret identity.
    pub id: Uuid,
    /// Immutable value revision. Updating a name never changes this selection.
    pub revision: NonZeroU64,
}

impl fmt::Display for SecretReference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.id, self.revision)
    }
}

fn invalid_reference(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

impl FromStr for SecretReference {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        let (id, revision) = value
            .split_once(':')
            .ok_or_else(|| invalid_reference("expected UUID:REVISION"))?;
        let id = Uuid::parse_str(id)
            .map_err(|_| invalid_reference("invalid secret reference identity"))?;
        let revision = revision
            .parse::<NonZeroU64>()
            .map_err(|_| invalid_reference("invalid secret reference revision"))?;
        if id.is_nil() || revision.get() > i64::MAX as u64 {
            return Err(invalid_reference("invalid secret reference"));
        }
        Ok(Self { id, revision })
    }
}

/// Environment names mapped to immutable managed value revisions.
pub type SecretBindings = BTreeMap<String, SecretReference>;

macro_rules! identity {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
            /// Allocate an independent random identity.
            pub fn new() -> Self {
                Self(Uuid::new_v4())
            }
        }
        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(formatter)
            }
        }
        impl FromStr for $name {
            type Err = uuid::Error;
            fn from_str(input: &str) -> Result<Self, Self::Err> {
                Uuid::parse_str(input).map(Self)
            }
        }
    };
}

identity!(
    NetworkId,
    "Identity of one private network, independent of its name."
);
identity!(
    ServiceId,
    "Identity of one private TCP service across backend replacements."
);

identity!(
    InstanceId,
    "Identity of a user-visible instance and its retained storage."
);
identity!(
    NodeId,
    "Persistent identity of a worker and its local storage lineage."
);
identity!(
    ClusterId,
    "Identity of one cluster authority and its trust root."
);
identity!(AgentId, "Identity of one worker-agent process incarnation.");

/// Ordered worker incarnation, independent of its kernel boot identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTag {
    /// Random identity allocated durably before connecting.
    pub id: AgentId,
    /// Monotonic generation retained in the worker journal.
    pub generation: NonZeroU64,
}

identity!(
    WorkloadId,
    "Identity of a declarative workload across its revisions."
);
identity!(
    RevisionId,
    "Identity of an immutable workload definition and launch selection."
);
identity!(
    VolumeId,
    "Identity of a named local disk, independent of instance lifetime."
);
identity!(
    LedgerId,
    "Identity of one ordered application ledger, independent of its name."
);
identity!(
    WorkspaceId,
    "Identity of a retained shared workspace, independent of its name."
);
identity!(
    WorkspaceAttachmentId,
    "Identity of a logical workspace attachment across execution grants."
);
identity!(
    WorkspaceGrantId,
    "Identity of one execution-scoped workspace grant."
);
identity!(
    AttemptId,
    "Identity of one VM boot. Never reused for another execution."
);
identity!(
    EgressGrantId,
    "Identity of one attempt's restricted-network authority."
);
identity!(OperationId, "Identity of an observable durable mutation.");
identity!(
    ReplicaId,
    "Identity of one workload-owned replica incarnation."
);
identity!(
    JobRunId,
    "Identity of one operator-requested finite job run and its bounded attempts."
);
identity!(
    JobGroupId,
    "Identity of a durable finite-job concurrency group."
);
identity!(
    PreparationId,
    "Identity of one image preparation operation."
);
identity!(
    RequestId,
    "Client-supplied idempotency identity, stable across a request retry."
);
identity!(
    TransferId,
    "Identity of one client transfer session and its temporary content pins."
);
identity!(
    DiskStagingId,
    "Identity of one private filesystem staging file and its formatter."
);

impl RequestId {
    /// Reserve a recognizable UUID namespace for controller-generated requests.
    /// These identities remain forbidden to operators after receipt collection.
    pub(crate) fn internal() -> Self {
        let mut bytes = *Uuid::new_v4().as_bytes();
        bytes[..4].copy_from_slice(b"cell");
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        Self(Uuid::from_bytes(bytes))
    }

    /// Whether this request belongs to Cell's reserved internal namespace.
    pub fn is_internal(self) -> bool {
        self.0.as_bytes()[..4] == *b"cell" && self.0.as_bytes()[6] >> 4 == 8
    }
}

impl AttemptId {
    /// Systemd service name derived exclusively from the validated identity.
    pub fn unit_name(self) -> String {
        format!("cell-vm-{self}.service")
    }
}

/// Desired state of the current attempt; automatic retry intent is recorded separately.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    /// Complete the initial launch, without automatic retries of uncertain work.
    Running,
    /// Stop execution while retaining instance files.
    Stopped,
    /// Remove owned resources once termination is confirmed.
    Absent,
}

/// Observable stage of an initial launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupStage {
    /// Intent exists, but no resources have been admitted.
    Admission,
    /// Private files and VM configuration are being created.
    Preparation,
    /// The supervisor is starting Firecracker and the guest runtime.
    Boot,
    /// Required logical workspaces are being restored before application launch.
    Workspaces,
    /// The agent is ready and application creation is in progress.
    Application,
}

impl fmt::Display for StartupStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Admission => "resource admission",
            Self::Preparation => "disk preparation",
            Self::Boot => "guest boot",
            Self::Workspaces => "required workspace mounts",
            Self::Application => "application launch",
        })
    }
}

/// A bounded startup diagnostic that contains no credentials or upstream text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum PendingReason {
    /// CPU promises exceed current host capacity.
    #[error("worker CPU capacity is unavailable")]
    CpuCapacity,
    /// Guest and helper memory cannot currently be reserved.
    #[error("worker memory capacity is unavailable")]
    MemoryCapacity,
    /// Every GPU of the worker is assigned to another instance.
    #[error("worker GPU capacity is unavailable")]
    GpuCapacity,
    /// Writable storage and cleanup headroom cannot currently be reserved.
    #[error("worker writable disk capacity is unavailable")]
    DiskCapacity,
    /// Shared helper ownership cannot currently be inspected.
    #[error("shared resource reservations are unavailable")]
    ReservationsUnavailable,
    /// Another admission dependency is temporarily at capacity.
    #[error("worker resource capacity is unavailable")]
    ResourceCapacity,
    /// The current attempt is waiting for its authenticated authority.
    #[error("authenticated controller authority is unavailable")]
    AuthorityUnavailable,
    /// Managed environment delivery cannot currently complete.
    #[error("managed secret delivery is unavailable")]
    SecretDeliveryUnavailable,
    /// Preparation is waiting for another temporary dependency.
    #[error("instance preparation is temporarily unavailable")]
    PreparationUnavailable,
}

impl PendingReason {
    pub(crate) fn into_io(self) -> io::Error {
        io::Error::new(io::ErrorKind::WouldBlock, self)
    }

    pub(crate) fn from_io(mut error: &(dyn Error + 'static)) -> Option<Self> {
        for _ in 0..16 {
            if let Some(reason) = error.downcast_ref::<Self>() {
                return Some(*reason);
            }
            error = if let Some(inner) = error
                .downcast_ref::<io::Error>()
                .and_then(io::Error::get_ref)
            {
                inner
            } else {
                error.source()?
            };
        }
        None
    }
}

/// Last authoritative execution observation. Unknown is distinct from an exit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ObservedState {
    /// Launch remains in progress.
    Pending {
        /// Current startup stage.
        stage: StartupStage,
        /// Current temporary blocker, cleared when startup advances.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },
    /// Application launched successfully.
    Running {
        /// Readiness remains separate from successful process creation.
        application_ready: bool,
        /// Last configured readiness check, separate from application execution.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<cell_protocol::readiness::Status>,
    },
    /// Execution has been confirmed stopped.
    Stopped {
        /// Present only when an actual application exit was observed.
        outcome: Option<ExitOutcome>,
    },
    /// Startup failed with no surviving execution. Partially allocated files remain owned.
    Failed {
        /// Stage at which startup failed.
        stage: StartupStage,
        /// Classified boundary rejection, when the owner supplied one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Category>,
        /// Failure diagnostic, excluding secret values.
        reason: String,
    },
    /// Execution or its outcome cannot currently be established.
    Unknown {
        /// Why recovery cannot establish execution state.
        reason: String,
    },
    /// Removal is pending confirmation of all owned-resource cleanup.
    Deleting,
    /// Resources are gone. The record remains as an idempotency tombstone.
    Removed,
}

impl fmt::Display for ObservedState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending { stage, reason } => {
                write!(f, "waiting for {stage}")?;
                if let Some(reason) = reason {
                    write!(f, ": {reason}")?;
                }
                Ok(())
            }
            Self::Running {
                application_ready: true,
                ..
            } => f.write_str("application is ready"),
            Self::Running {
                readiness: Some(status),
                ..
            } => match &status.last_result {
                Some(cell_protocol::readiness::CheckResult::Success) => {
                    f.write_str("application is running; readiness threshold is not yet met")
                }
                Some(result) => write!(f, "application is running; {result}"),
                None => f.write_str("application is running; waiting for a readiness result"),
            },
            Self::Running { .. } => f.write_str("application is running"),
            Self::Stopped {
                outcome: Some(ExitOutcome::Code(code)),
            } => write!(f, "application exited with status {code}"),
            Self::Stopped {
                outcome: Some(ExitOutcome::Signal(signal)),
            } => write!(f, "application terminated by signal {signal}"),
            Self::Stopped { outcome: None } => {
                f.write_str("application stopped; exit status is unknown")
            }
            Self::Failed { stage, reason, .. } => write!(f, "{stage} failed: {reason}"),
            Self::Unknown { reason } => write!(f, "execution outcome is unknown: {reason}"),
            Self::Deleting => f.write_str("removal is waiting for resource cleanup"),
            Self::Removed => f.write_str("resources removed"),
        }
    }
}

/// What executes an instance.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    /// A Firecracker microVM.
    #[default]
    Firecracker,
    /// A Docker container with the guest agent as its init process.
    Docker,
}

impl fmt::Display for Runtime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Firecracker => "firecracker",
            Self::Docker => "docker",
        })
    }
}

impl Runtime {
    /// Host memory an attempt needs beyond its configured memory.
    pub(crate) fn supervisor_memory_mib(self, isolation: Isolation) -> u64 {
        match (self, isolation) {
            (Self::Firecracker, _) => SUPERVISOR_MEMORY_MIB,
            (Self::Docker, Isolation::Standard) => CONTAINER_SUPERVISOR_MEMORY_MIB,
            (Self::Docker, Isolation::Gvisor) => GVISOR_SUPERVISOR_MEMORY_MIB,
        }
    }

    /// Refuse an isolation this runtime cannot provide.
    pub(crate) fn validate_isolation(self, isolation: Isolation) -> io::Result<()> {
        match (self, isolation) {
            (Self::Firecracker, Isolation::Gvisor) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "gvisor isolation requires the docker runtime",
            )),
            _ => Ok(()),
        }
    }

    /// Refuse a specification that asks for something this runtime lacks.
    pub(crate) fn validate(self, spec: &InstanceSpec) -> io::Result<()> {
        self.validate_isolation(spec.isolation)?;
        let missing = match self {
            Self::Firecracker if spec.resources.gpus > 0 => Some("gpus"),
            Self::Firecracker => None,
            Self::Docker if matches!(spec.egress, EgressPolicy::Brokered(_)) => {
                Some("brokered egress")
            }
            Self::Docker if spec.private_network.is_some() => Some("private networks"),
            Self::Docker if !spec.workspaces.is_empty() => Some("workspaces"),
            Self::Docker => None,
        };
        match missing {
            Some(feature) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("the {self} runtime does not support {feature} yet"),
            )),
            None => Ok(()),
        }
    }
}

impl FromStr for Runtime {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "firecracker" => Ok(Self::Firecracker),
            "docker" => Ok(Self::Docker),
            _ => Err("runtime requires firecracker or docker"),
        }
    }
}

/// What stands between an instance's application and the host kernel.
#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    /// What the runtime provides: a microVM for Firecracker, a `runc`
    /// container sharing the host kernel for Docker.
    #[default]
    Standard,
    /// gVisor's user-space kernel, for Docker instances.
    Gvisor,
}

impl Isolation {
    pub(crate) fn is_standard(&self) -> bool {
        *self == Self::Standard
    }
}

impl fmt::Display for Isolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Standard => "standard",
            Self::Gvisor => "gvisor",
        })
    }
}

impl FromStr for Isolation {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "standard" => Ok(Self::Standard),
            "gvisor" => Ok(Self::Gvisor),
            _ => Err("isolation requires standard or gvisor"),
        }
    }
}

/// Host admission limits. These are enforced outside the guest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceLimits {
    /// Number of virtual CPUs.
    pub vcpus: u8,
    /// Guest RAM in MiB, excluding host overhead.
    pub memory_mib: u32,
    /// Preallocated private writable disk capacity in MiB.
    pub writable_mib: u32,
    /// Whole GPUs, assigned to the instance until it is removed.
    #[serde(default, skip_serializing_if = "no_gpus")]
    pub gpus: u8,
}

fn no_gpus(gpus: &u8) -> bool {
    *gpus == 0
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            vcpus: 1,
            memory_mib: 512,
            writable_mib: 2048,
            gpus: 0,
        }
    }
}

/// Immutable resolved configuration for one instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceSpec {
    /// Initial workspace identities, materialized atomically with instance creation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<Mount>,
    /// Fixed private network and explicit service permissions, independent of egress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,
    /// Immutable managed selections, supplied to a supervisor through a private stream.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,
    /// Pinned ledgers reachable through the guest's local Cell socket.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,
    /// What the guest may start as children through its local Cell socket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<crate::guest::Budget>,
    /// Automatic policy selected before acquisition; omitted values never restart.
    #[serde(default)]
    pub restart: Policy,
    /// Remove instance-owned data after a confirmed terminal result.
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_remove: bool,
    /// Immutable local disk identities selected before creation.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::Mount>,
    /// Immutable egress selection; omitted selections remain isolated.
    #[serde(default)]
    pub egress: EgressPolicy,
    /// Explicit host TCP bindings, scoped to this instance and boot attempt.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,
    /// Operator-visible name, unique among retained instances.
    pub name: String,
    /// Content identity of an imported prepared image.
    pub image: String,
    /// Resolved application argument array.
    pub argv: Vec<String>,
    /// Resolved application environment, stored outside reusable images.
    pub env: BTreeMap<String, String>,
    /// Image-local identity, working directory, stop signal, and readiness probe.
    #[serde(default)]
    pub process: cell_protocol::ProcessSettings,
    /// Limits reserved before VM allocation.
    pub resources: ResourceLimits,
    /// What executes the instance.
    #[serde(default)]
    pub runtime: Runtime,
    /// What stands between the application and the host kernel.
    #[serde(default, skip_serializing_if = "Isolation::is_standard")]
    pub isolation: Isolation,
}

impl InstanceSpec {
    /// Validate guest mount paths before admitting host or worker side effects.
    pub(crate) fn validate_storage(&self) -> io::Result<()> {
        crate::volume::validate_targets(self.mounts.iter().map(|mount| mount.target.as_str()))?;
        Mount::validate_all(&self.workspaces)?;
        if self.workspaces.iter().any(|workspace| {
            self.mounts.iter().any(|block| {
                cell_protocol::workspace::targets_overlap(&workspace.target, &block.target)
            })
        }) {
            return Err(io::Error::other("workspace target overlaps a block volume"));
        }
        Ok(())
    }
    /// Storage requiring confirmed release before automatic replacement.
    pub(crate) fn has_exclusive_storage(&self) -> bool {
        !self.mounts.is_empty()
            || self
                .workspaces
                .iter()
                .any(|mount| mount.access == Access::ReadWrite)
    }
    /// Trusted union of private listening ports and host publications.
    pub(crate) fn tcp_ports(&self) -> io::Result<BTreeSet<NonZeroU16>> {
        crate::private_network::tcp_ports(&self.published_ports, self.private_network.as_ref())
    }

    /// Conservative host reservation, including optional resolver and kernel state.
    pub(crate) fn reserved_memory_mib(&self) -> io::Result<u64> {
        reserved_memory_mib(
            &self.resources,
            self.egress,
            self.private_network.is_some(),
            self.runtime,
            self.isolation,
        )
    }
}

/// Supervisor and VMM process overhead beyond guest memory.
pub(crate) const SUPERVISOR_MEMORY_MIB: u64 = 128;
/// Supervisor overhead of a container, whose application memory is its limit.
const CONTAINER_SUPERVISOR_MEMORY_MIB: u64 = 32;
/// A gVisor container also runs its sentry and gofer outside its memory limit.
const GVISOR_SUPERVISOR_MEMORY_MIB: u64 = 96;

/// Per-execution host memory: guest, supervisor, and attempt-owned network helpers.
/// Node-shared peer runtime and authority overhead is charged once by the worker.
pub(crate) fn reserved_memory_mib(
    resources: &ResourceLimits,
    egress: EgressPolicy,
    private_network: bool,
    runtime: Runtime,
    isolation: Isolation,
) -> io::Result<u64> {
    Ok(execution_memory_mib(
        resources,
        egress,
        private_network,
        runtime.supervisor_memory_mib(isolation),
        crate::egress::Budget::load()?.memory_mib(),
    ))
}

/// The one per-execution memory formula, shared by worker admission and controller
/// placement. Placement supplies the overheads a worker reported for itself.
pub(crate) fn execution_memory_mib(
    resources: &ResourceLimits,
    egress: EgressPolicy,
    private_network: bool,
    supervisor_mib: u64,
    network_mib: u64,
) -> u64 {
    u64::from(resources.memory_mib)
        .saturating_add(supervisor_mib)
        .saturating_add(crate::private_network::gateway_memory_mib(private_network))
        .saturating_add(if egress != EgressPolicy::None || private_network {
            network_mib
        } else {
            0
        })
        .saturating_add(if egress.policy().is_some() {
            crate::egress::gateway::MEMORY_MIB
        } else {
            0
        })
}

/// Original named-image launch request, compared before resolving mutable names.
/// Observation options such as attached output are client preferences, not input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunSpec {
    /// Reusable filesystem template selected instead of an OCI image.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,
    /// Original workspace selections, pinned before deferred acquisition.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<MountRequest>,
    /// Resolved private network identity and explicit service permissions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,
    /// Managed environment selections, separate from ordinary environment overrides.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,
    /// Ledger selections, pinned to immutable ledgers when the run is accepted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,
    /// What the guest may start as children through its local Cell socket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<crate::guest::Budget>,
    /// Explicit readiness policy, independent of image process creation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<cell_protocol::ReadinessProbe>,
    /// Immutable retry policy, independent of attached output or image defaults.
    #[serde(default)]
    pub restart: Policy,
    /// Persisted cleanup policy, independent of whether the caller detaches.
    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_remove: bool,
    /// Original named storage selections, pinned before acquisition.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::MountRequest>,
    /// Immutable egress selection, separate from image defaults.
    #[serde(default)]
    pub egress: EgressPolicy,
    /// Requested host TCP publications, independent of mutable image metadata.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,
    /// Requested instance name, including the client's UUID-based default.
    pub name: String,
    /// Requested local alias or registry reference, before selecting content.
    pub image: String,
    /// Acquire missing registry content, or require an already cached image.
    #[serde(default, skip_serializing_if = "PullPolicy::is_missing")]
    pub pull_policy: PullPolicy,
    /// Command override. Empty means use the image command.
    #[serde(default)]
    pub argv: Vec<String>,
    /// Entrypoint override. An empty string explicitly clears the entrypoint.
    pub entrypoint: Option<String>,
    /// Explicit environment values, merged over image defaults.
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    /// Optional absolute image-local directory.
    pub working_directory: Option<String>,
    /// Optional image-local identity.
    pub user: Option<String>,
    /// Optional application stop signal.
    pub stop_signal: Option<cell_protocol::StopSignal>,
    /// Requested VM and private disk limits.
    pub resources: ResourceLimits,
    /// What executes the instance.
    #[serde(default)]
    pub runtime: Runtime,
    /// What stands between the application and the host kernel.
    #[serde(default, skip_serializing_if = "Isolation::is_standard")]
    pub isolation: Isolation,
}

/// Registry access permitted for a new logical creation.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullPolicy {
    /// Use cached content, acquiring the requested reference only when absent.
    #[default]
    Missing,
    /// Require cached content without initiating registry access.
    Never,
}

impl PullPolicy {
    fn is_missing(&self) -> bool {
        *self == Self::Missing
    }
}

impl FromStr for PullPolicy {
    type Err = &'static str;
    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "missing" => Ok(Self::Missing),
            "never" => Ok(Self::Never),
            _ => Err("pull policy must be missing or never"),
        }
    }
}

/// Immutable source chosen before acquisition or preparation has completed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunSource {
    /// Template and effective launch configuration frozen at acceptance.
    Template {
        /// Immutable template identity, independent of later name reuse.
        template: Uuid,
        /// Content digest of the immutable filesystem-template manifest.
        manifest: cell_image::ContentDigest,
        /// Effective launch configuration, including immutable image selection.
        spec: Box<InstanceSpec>,
    },
    /// Acquire through one independently identified durable pull request.
    Registry {
        /// Normalized reference, independent of future local alias changes.
        reference: cell_registry::RegistryReference,
        /// Stable child operation allocated with the parent request.
        pull_request: RequestId,
    },
    /// Wait for an already accepted local image preparation.
    Preparation {
        /// Stable preparation selected before consulting its mutable alias again.
        preparation: PreparationId,
    },
}

/// Observable progress before an application instance has been committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStage {
    /// A pinned source is ready, but local execution capacity is unavailable.
    Capacity,
    /// The parent exists and its child job has not yet started.
    Queued,
    /// Resolving registry metadata.
    Resolving,
    /// Downloading the pinned source content.
    Transferring,
    /// Waiting for a verified prepared filesystem.
    Preparing,
}

/// Terminal parent outcomes cannot return to acquisition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunState {
    /// Source acquisition or preparation remains pending.
    Pending {
        /// Last authoritative child progress.
        stage: RunStage,
    },
    /// The instance and original creation operation were committed atomically.
    Created {
        /// Committed instance identity, retained after removal.
        instance: InstanceId,
    },
    /// Creation failed before any application instance was committed.
    Failed {
        /// Diagnostic excluding transient registry credentials.
        reason: String,
    },
    /// The operator prevented this request from creating an instance.
    Cancelled,
}

/// Durable launch input and source ownership before an application VM exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    /// Workspace identities pinned when this request was accepted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<Mount>,
    /// Explicit enrolled execution target; absent means the local worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,
    /// Volume IDs pinned when this request was first accepted.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::Mount>,
    /// Stable logical creation identity supplied by the caller.
    pub request_id: RequestId,
    /// Original launch input, compared before current aliases or cache files.
    pub run: RunSpec,
    /// Immutable child pull or preparation selected at acceptance.
    pub source: RunSource,
    /// Parent progress or terminal result.
    pub state: RunState,
}

impl RunSpec {
    /// Validate overrides before admitting acquisition or reserving a name.
    pub fn validate(&self) -> io::Result<()> {
        self.runtime.validate_isolation(self.isolation)?;
        if let Some(template) = &self.template {
            validate_instance_selector(template)?;
            if self.runtime != Runtime::Firecracker {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "filesystem templates require the firecracker runtime",
                ));
            }
            if !self.image.is_empty() {
                return Err(io::Error::other(
                    "select either an image or a filesystem template",
                ));
            }
        } else if self.image.is_empty() {
            return Err(io::Error::other(
                "run requires an image or filesystem template",
            ));
        }
        if let Some(attachment) = &self.private_network {
            attachment.validate()?;
        }
        #[cfg(target_os = "linux")]
        crate::secrets::validate_bindings(&self.secret_environment, &self.environment)?;
        ledger::validate_bindings(&self.ledgers)?;
        if let Some(budget) = &self.children {
            budget.validate()?;
        }
        crate::restart::validate(self.restart, self.auto_remove)?;
        if let Some(probe) = &self.readiness {
            probe.validate()?;
        }
        crate::volume::MountRequest::validate_all(&self.mounts)?;
        MountRequest::validate_all(&self.workspaces)?;
        if self.workspaces.iter().any(|workspace| {
            self.mounts.iter().any(|block| {
                cell_protocol::workspace::targets_overlap(&workspace.target, &block.target)
            })
        }) {
            return Err(io::Error::other("workspace target overlaps a block volume"));
        }
        ports::validate(&self.published_ports)?;
        crate::private_network::tcp_ports(&self.published_ports, self.private_network.as_ref())?;
        validate_launch_input(&self.name, &self.resources, &self.argv, &self.environment)?;
        if self
            .entrypoint
            .as_ref()
            .is_some_and(|value| value.len() > 4096 || value.contains('\0'))
        {
            return Err(io::Error::other("invalid entrypoint override"));
        }
        cell_protocol::ExecOverrides {
            user: self.user.clone(),
            working_directory: self.working_directory.clone(),
            environment: Default::default(),
        }
        .validate()
    }
}

/// Validate a name or UUID used to select an existing instance.
/// Selectors retain the historical 128-byte bound; new names are limited to 63.
pub fn validate_instance_selector(target: &str) -> io::Result<()> {
    if target.is_empty()
        || target.len() > 128
        || !target
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid instance target",
        ));
    }
    Ok(())
}

/// Validate a new instance name without changing the existing selector grammar.
pub fn validate_instance_name(name: &str) -> io::Result<()> {
    validate_instance_selector(name)?;
    if name.len() > 63 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "name must contain 1 to 63 letters, digits, hyphens, or underscores",
        ));
    }
    Ok(())
}

pub(crate) fn validate_launch_input(
    name: &str,
    resources: &ResourceLimits,
    argv: &[String],
    env: &BTreeMap<String, String>,
) -> io::Result<()> {
    validate_instance_name(name)?;
    if !(1..=32).contains(&resources.vcpus)
        || !(128..=32768).contains(&resources.memory_mib)
        || !(32..=262144).contains(&resources.writable_mib)
    {
        return Err(io::Error::other(
            "invalid resources: vcpus 1..32, memory 128..32768 MiB, writable disk 32..262144 MiB",
        ));
    }
    validate_application_input(argv, env)
}

pub(crate) fn validate_application_input(
    argv: &[String],
    env: &BTreeMap<String, String>,
) -> io::Result<()> {
    if argv.len() > 128
        || argv
            .iter()
            .any(|value| value.len() > 4096 || value.contains('\0'))
        || env.len() > 128
        || env.iter().any(|(key, value)| {
            key.is_empty()
                || key.len() > 128
                || key.contains(['=', '\0'])
                || value.len() > 4096
                || value.contains('\0')
        })
    {
        return Err(io::Error::other(
            "invalid application arguments or environment",
        ));
    }
    Ok(())
}

/// Original launch input and the immutable OCI selection committed with it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedCreation {
    /// Input compared for future retries before resolving a local image name.
    pub run: RunSpec,
    /// Selected image or filesystem-template manifest content digest.
    pub manifest: cell_image::ContentDigest,
}

/// Durable controller record for one instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    /// Logical mounts frozen when this attempt was created, before dispatch.
    /// Dynamic attachments become required on the next application execution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,
    /// Controller-owned group membership; callers cannot set this through launch input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_group: Option<JobGroupId>,
    /// Explicit enrolled execution target; absent means the local worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,
    /// Controller-selected owner of stable service publications, never caller input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,
    /// Historical attempts collected after confirmed termination.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub pruned_attempts: u64,
    /// Durable automatic retry state; absent means disabled.
    #[serde(default, skip_serializing_if = "crate::restart::Control::is_disabled")]
    pub restart: Control,
    /// Final metadata retained before automatic removal of execution files.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<Completion>,
    /// Identity of retained execution environment.
    pub id: InstanceId,
    /// Identity of the current boot attempt.
    pub attempt: AttemptId,
    /// Preceding attempt establishing the retained-disk requirement. Admission
    /// retries before any allocation leave this absent; history still records them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_attempt: Option<AttemptId>,
    /// Immutable launch configuration.
    pub spec: InstanceSpec,
    /// Original named-image input, committed atomically with its resolution.
    /// Absent for resolved API requests.
    #[serde(default)]
    pub creation_input: Option<NamedCreation>,
    /// Current lifecycle intent or convergence after a terminal observation.
    pub desired: DesiredState,
    /// Last accepted worker observation.
    pub observed: ObservedState,
    /// Current asynchronous mutation.
    pub operation: OperationId,
}

/// One application attempt's retained outcome. Logs use this attempt identity.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    /// Boot identity, distinct from the retained instance.
    pub id: AttemptId,
    /// Owning instance.
    pub instance: InstanceId,
    /// Final outcome for a historical attempt, or the current observation.
    pub observed: ObservedState,
}

/// Immutable result of a termination-confirmed automatic completion.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Completion {
    /// The actual stopped or failed application attempt.
    pub attempt: Attempt,
    /// Original application-log end, retained even after bounded tail eviction.
    pub application_end: u64,
    /// Original serial-log end.
    pub serial_end: u64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Durable instance lifecycle actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    /// Create an instance and launch its application.
    Create,
    /// Launch another attempt using the retained instance configuration and disk.
    Start,
    /// Stop an instance without removing storage.
    Stop,
    /// Remove an instance's owned resources.
    Remove,
}

/// Durable operation outcome.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OperationState {
    /// Reconciliation has remaining work.
    Pending,
    /// Requested state was confirmed.
    Complete,
    /// Request failed with an observable reason.
    Failed {
        /// Operator-facing diagnostic.
        reason: String,
        /// Classified startup or boundary failure, when known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Category>,
    },
}

/// Origin of accepted lifecycle intent, kept distinct across mutation replays.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationSource {
    /// Explicit lifecycle intent, including its delegated cleanup.
    #[default]
    Operator,
    /// Internal child operation of a durable automatic restart plan.
    Restart,
    /// Controller-owned stop or removal during a service revision transition.
    Rollout,
    /// A finite job's controller-owned stop or retained-instance retry.
    Job,
}

impl OperationSource {
    /// Operator operations omit the field from their serialized representation.
    pub fn is_operator(&self) -> bool {
        *self == Self::Operator
    }
}

/// Idempotent mutation record kept independently of a connection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Operation {
    /// Distinguishes a replayed policy child from a new operator mutation.
    #[serde(default, skip_serializing_if = "OperationSource::is_operator")]
    pub source: OperationSource,
    /// Stable operation identity.
    pub id: OperationId,
    /// Request identity to deduplicate retries.
    pub request: RequestId,
    /// Target resource.
    pub instance: InstanceId,
    /// Attempt selected when this operation was accepted, including on retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,
    /// Requested action.
    pub action: OperationKind,
    /// Current result.
    pub state: OperationState,
}

/// Process identity sufficient to reject a reused PID during recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    /// Host process ID.
    pub pid: u32,
    /// Linux /proc start time measured in clock ticks since boot.
    pub start_ticks: u64,
}

/// Durable cleanup progress, separate from the application's observed outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupState {
    /// Host termination has not yet been confirmed.
    #[default]
    Pending,
    /// Execution has stopped; deleting its metadata is now safe to resume.
    TerminationConfirmed,
    /// All owned files have been removed.
    ResourcesRemoved,
}

/// Worker-owned resources. Paths are derived from IDs and a configured state root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRecord {
    /// Owner instance.
    pub instance: InstanceId,
    /// Boot identity, also used for service and directory names.
    pub attempt: AttemptId,
    /// Host boot identity from the kernel.
    pub host_boot_id: String,
    /// Known supervisor identity, if it was observed after launch.
    pub supervisor: Option<ProcessIdentity>,
    /// Last worker observation, persisted independently of the controller.
    pub observed: ObservedState,
    /// Cleanup proof survives removal of supervisor metadata.
    #[serde(default)]
    pub cleanup: CleanupState,
}

/// Shared monotonic observation rules for controller state and worker projections.
pub(crate) fn accepts_observation(
    instance: &Instance,
    attempt: AttemptId,
    observed: &ObservedState,
) -> bool {
    if instance.attempt != attempt || matches!(instance.observed, ObservedState::Removed) {
        return false;
    }
    if *observed == ObservedState::Removed && instance.desired != DesiredState::Absent {
        return false;
    }
    if matches!(instance.observed, ObservedState::Stopped { .. })
        && !matches!(
            observed,
            ObservedState::Stopped { .. } | ObservedState::Removed
        )
    {
        return false;
    }
    match (&instance.observed, observed) {
        (
            ObservedState::Stopped {
                outcome: Some(known),
            },
            ObservedState::Stopped { outcome },
        ) if outcome.as_ref() != Some(known) => return false,
        (ObservedState::Failed { .. }, _)
            if *observed != ObservedState::Removed && *observed != instance.observed =>
        {
            return false;
        }
        (ObservedState::Pending { stage: old, .. }, ObservedState::Pending { stage: new, .. })
            if new < old =>
        {
            return false;
        }
        (ObservedState::Running { .. }, ObservedState::Pending { .. }) => return false,
        _ => {}
    }
    if matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    ) && matches!(
        observed,
        ObservedState::Pending { .. } | ObservedState::Running { .. }
    ) {
        return false;
    }
    if instance.desired == DesiredState::Absent && *observed != ObservedState::Removed {
        return false;
    }
    true
}
