use std::{
    collections::{BTreeMap, BTreeSet},
    error::Error,
    fmt, io,
    num::{NonZeroU16, NonZeroU64},
    str::FromStr,
};

use cell_protocol::ExitOutcome;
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

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SecretReference {
    pub id: Uuid,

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentTag {
    pub id: AgentId,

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
    pub(crate) fn internal() -> Self {
        let mut bytes = *Uuid::new_v4().as_bytes();
        bytes[..4].copy_from_slice(b"cell");
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        Self(Uuid::from_bytes(bytes))
    }

    pub fn is_internal(self) -> bool {
        self.0.as_bytes()[..4] == *b"cell" && self.0.as_bytes()[6] >> 4 == 8
    }
}

impl AttemptId {
    pub fn unit_name(self) -> String {
        format!("cell-vm-{self}.service")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DesiredState {
    Running,

    Stopped,

    Absent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StartupStage {
    Admission,

    Preparation,

    Boot,

    Workspaces,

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum PendingReason {
    #[error("worker CPU capacity is unavailable")]
    CpuCapacity,

    #[error("worker memory capacity is unavailable")]
    MemoryCapacity,

    #[error("worker GPU capacity is unavailable")]
    GpuCapacity,

    #[error("worker writable disk capacity is unavailable")]
    DiskCapacity,

    #[error("shared resource reservations are unavailable")]
    ReservationsUnavailable,

    #[error("worker resource capacity is unavailable")]
    ResourceCapacity,

    #[error("authenticated controller authority is unavailable")]
    AuthorityUnavailable,

    #[error("managed secret delivery is unavailable")]
    SecretDeliveryUnavailable,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ObservedState {
    Pending {
        stage: StartupStage,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason: Option<PendingReason>,
    },

    Running {
        application_ready: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        readiness: Option<cell_protocol::readiness::Status>,
    },

    Stopped {
        outcome: Option<ExitOutcome>,
    },

    Failed {
        stage: StartupStage,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Category>,

        reason: String,
    },

    Unknown {
        reason: String,
    },

    Deleting,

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

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Runtime {
    #[default]
    Firecracker,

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
    pub(crate) fn supervisor_memory_mib(self, isolation: Isolation) -> u64 {
        match (self, isolation) {
            (Self::Firecracker, _) => SUPERVISOR_MEMORY_MIB,
            (Self::Docker, Isolation::Standard) => CONTAINER_SUPERVISOR_MEMORY_MIB,
            (Self::Docker, Isolation::Gvisor) => GVISOR_SUPERVISOR_MEMORY_MIB,
        }
    }

    pub(crate) fn validate_isolation(self, isolation: Isolation) -> io::Result<()> {
        match (self, isolation) {
            (Self::Firecracker, Isolation::Gvisor) => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "gvisor isolation requires the docker runtime",
            )),
            _ => Ok(()),
        }
    }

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

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum Isolation {
    #[default]
    Standard,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceLimits {
    pub vcpus: u8,

    pub memory_mib: u32,

    pub writable_mib: u32,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstanceSpec {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<Mount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<crate::guest::Budget>,

    #[serde(default)]
    pub restart: Policy,

    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_remove: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::Mount>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    pub name: String,

    pub image: String,

    pub argv: Vec<String>,

    pub env: BTreeMap<String, String>,

    #[serde(default)]
    pub process: cell_protocol::ProcessSettings,

    pub resources: ResourceLimits,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "Isolation::is_standard")]
    pub isolation: Isolation,
}

impl InstanceSpec {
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

    pub(crate) fn has_exclusive_storage(&self) -> bool {
        !self.mounts.is_empty()
            || self
                .workspaces
                .iter()
                .any(|mount| mount.access == Access::ReadWrite)
    }

    pub(crate) fn tcp_ports(&self) -> io::Result<BTreeSet<NonZeroU16>> {
        crate::private_network::tcp_ports(&self.published_ports, self.private_network.as_ref())
    }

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

pub(crate) const SUPERVISOR_MEMORY_MIB: u64 = 128;

const CONTAINER_SUPERVISOR_MEMORY_MIB: u64 = 32;

const GVISOR_SUPERVISOR_MEMORY_MIB: u64 = 96;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub template: Option<String>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<MountRequest>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<crate::guest::Budget>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<cell_protocol::ReadinessProbe>,

    #[serde(default)]
    pub restart: Policy,

    #[serde(default, skip_serializing_if = "is_false")]
    pub auto_remove: bool,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::MountRequest>,

    #[serde(default)]
    pub egress: EgressPolicy,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,

    pub name: String,

    pub image: String,

    #[serde(default, skip_serializing_if = "PullPolicy::is_missing")]
    pub pull_policy: PullPolicy,

    #[serde(default)]
    pub argv: Vec<String>,

    pub entrypoint: Option<String>,

    #[serde(default)]
    pub environment: BTreeMap<String, String>,

    pub working_directory: Option<String>,

    pub user: Option<String>,

    pub stop_signal: Option<cell_protocol::StopSignal>,

    pub resources: ResourceLimits,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default, skip_serializing_if = "Isolation::is_standard")]
    pub isolation: Isolation,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PullPolicy {
    #[default]
    Missing,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunSource {
    Template {
        template: Uuid,

        manifest: cell_image::ContentDigest,

        spec: Box<InstanceSpec>,
    },

    Registry {
        reference: cell_registry::RegistryReference,

        pull_request: RequestId,
    },

    Preparation {
        preparation: PreparationId,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStage {
    Capacity,

    Queued,

    Resolving,

    Transferring,

    Preparing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunState {
    Pending { stage: RunStage },

    Created { instance: InstanceId },

    Failed { reason: String },

    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RunIntent {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<Mount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<crate::volume::Mount>,

    pub request_id: RequestId,

    pub run: RunSpec,

    pub source: RunSource,

    pub state: RunState,
}

impl RunSpec {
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedCreation {
    pub run: RunSpec,

    pub manifest: cell_image::ContentDigest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Instance {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<cell_protocol::workspace::RequiredMount>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_group: Option<JobGroupId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publisher: Option<WorkloadId>,

    #[serde(default, skip_serializing_if = "is_zero")]
    pub pruned_attempts: u64,

    #[serde(default, skip_serializing_if = "crate::restart::Control::is_disabled")]
    pub restart: Control,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<Completion>,

    pub id: InstanceId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_attempt: Option<AttemptId>,

    pub spec: InstanceSpec,

    #[serde(default)]
    pub creation_input: Option<NamedCreation>,

    pub desired: DesiredState,

    pub observed: ObservedState,

    pub operation: OperationId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Attempt {
    pub id: AttemptId,

    pub instance: InstanceId,

    pub observed: ObservedState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Completion {
    pub attempt: Attempt,

    pub application_end: u64,

    pub serial_end: u64,
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationKind {
    Create,

    Start,

    Stop,

    Remove,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OperationState {
    Pending,

    Complete,

    Failed {
        reason: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Category>,
    },
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OperationSource {
    #[default]
    Operator,

    Restart,

    Rollout,

    Job,
}

impl OperationSource {
    pub fn is_operator(&self) -> bool {
        *self == Self::Operator
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Operation {
    #[serde(default, skip_serializing_if = "OperationSource::is_operator")]
    pub source: OperationSource,

    pub id: OperationId,

    pub request: RequestId,

    pub instance: InstanceId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<AttemptId>,

    pub action: OperationKind,

    pub state: OperationState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,

    pub start_ticks: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CleanupState {
    #[default]
    Pending,

    TerminationConfirmed,

    ResourcesRemoved,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerRecord {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub host_boot_id: String,

    pub supervisor: Option<ProcessIdentity>,

    pub observed: ObservedState,

    #[serde(default)]
    pub cleanup: CleanupState,
}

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
