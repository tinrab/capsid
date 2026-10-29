//! Declarative workload definitions, immutable revisions, and local reconciliation.

use std::{collections::BTreeMap, io};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        Instance, InstanceId, PullPolicy, ReplicaId, RequestId, ResourceLimits, RevisionId,
        RunSpec, WorkloadId,
    },
    egress::EgressPolicy,
    ports::PublishedPort,
    volume::MountRequest,
};

/// Capability for deployment and uniform replica inspection.
pub const VERSION: u32 = 9;

mod http;
pub use http::{Http, HttpInspection};
/// Local finite jobs may pin a reusable filesystem template before queue admission.
pub const TEMPLATE_JOB_VERSION: u32 = 1;
/// Local services pin filesystem templates across scaling, updates, and rollback.
pub const TEMPLATE_SERVICE_VERSION: u32 = 1;
/// Opt-in placement on enrolled workers with transactional resource promises.
pub const PLACEMENT_VERSION: u32 = 1;
/// Bound the local declarative reconciliation queue independently of run admission.
pub const MAX_WORKLOADS: usize = 128;
/// Bound local desired replicas and routing membership consistently.
pub const MAX_REPLICAS: u16 = 16;
/// Bound active and retiring incarnations while mutations race cleanup.
pub(crate) const MAX_OWNED_REPLICAS: usize = 64;
fn initial_generation() -> u64 {
    1
}

/// Desired configuration selected by a deployment, scale, or rollback receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredSelection {
    /// Immutable application configuration.
    pub revision: RevisionId,
    /// Accepted count; replay never reasserts it.
    pub replicas: u16,
    /// Desired configuration generation, independent of individual launches.
    pub generation: u64,
    /// Template rollout generation; count changes do not alter it.
    pub template_generation: u64,
}

/// Explicit count change using the workload mutation receipt namespace.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleRequest {
    /// Stable identity across lost responses and subsequent name reuse.
    pub request_id: RequestId,
    /// New desired count.
    pub replicas: u16,
}

/// Capability for immutable revision replacement and explicit pinned rollback.
pub const UPDATE_VERSION: u32 = 4;

pub(crate) fn same_bindings(left: &[PublishedPort], right: &[PublishedPort]) -> bool {
    left.len() == right.len()
        && left.iter().all(|binding| {
            right.iter().any(|other| {
                binding.bind_address == other.bind_address && binding.host_port == other.host_port
            })
        })
}

/// Replacement strategy; local block volumes require stop-before-start.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpdateStrategy {
    /// Keep the previous service running until the candidate is ready.
    #[default]
    Rolling,
    /// Confirm previous execution termination before creating its replacement.
    StopBeforeStart,
}

/// Timing and replacement policy persisted with each revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateSettings {
    /// Replacement strategy.
    pub strategy: UpdateStrategy,
    /// Maximum candidate startup/readiness duration, excluding capacity waits.
    pub ready_timeout_ms: u64,
    /// Maximum time to drain previous connections after route acknowledgement.
    pub drain_timeout_ms: u64,
}

impl Default for UpdateSettings {
    fn default() -> Self {
        Self {
            strategy: UpdateStrategy::Rolling,
            ready_timeout_ms: 60_000,
            drain_timeout_ms: 5_000,
        }
    }
}

/// Execution selected by one deployment or rollback request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    /// Immutable definition.
    pub revision: RevisionId,
    /// Fresh creation identity, independent of the definition on rollback.
    pub run_request: RequestId,
}

/// Persisted progress for one candidate. Failed candidates are removed before
/// another rollout may start; a successful candidate is the serving instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UpdatePhase {
    /// Acquisition or resource admission, without replacing the serving launch.
    Preparing {
        /// Capacity or fencing diagnostic.
        blocked: Option<String>,
    },
    /// A candidate exists and has a bounded readiness deadline.
    Starting {
        /// Boot-relative startup deadline.
        deadline: crate::restart::BootTime,
    },
    /// Serving selection changed; wait for publisher acknowledgement.
    Switching,
    /// The publisher acknowledged the replacement; existing old connections may drain.
    Draining {
        /// Boot-relative connection deadline.
        deadline: crate::restart::BootTime,
    },
    /// Route acknowledgement and drain completed; previous execution is being removed.
    Retiring,
    /// Cancel acquisition and confirm candidate teardown, preserving the old selection.
    Aborting {
        /// Original failure diagnostic.
        reason: String,
    },
    /// Previous execution has been removed.
    Succeeded,
    /// Candidate teardown has completed.
    Failed {
        /// Original failure diagnostic.
        reason: String,
    },
}

impl UpdatePhase {
    /// Whether another deployment can replace this completed rollout record.
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed { .. })
    }
}

/// One durable revision transition and its idempotent cleanup requests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rollout {
    /// Explicit node-drain operation that authorized this otherwise ordinary rollout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<crate::drain::Migration>,
    /// Template operation that owns this candidate.
    #[serde(default = "initial_generation")]
    pub generation: u64,
    /// Serving generation to restore if promotion is aborted.
    #[serde(default)]
    pub previous_generation: u64,
    /// Candidate revision and launch.
    pub selection: Selection,
    /// Prior serving selection.
    pub previous: Selection,
    /// Previous service instance, retained until replacement or removal finishes.
    pub previous_instance: InstanceId,
    /// Selected replacement policy.
    pub settings: UpdateSettings,
    /// Progress distinct from either application's observed state.
    pub phase: UpdatePhase,
    /// Stable previous-instance stop request.
    pub stop: RequestId,
    /// Stable previous-instance removal request.
    pub remove: RequestId,
    /// Stable candidate stop request for failed updates or removal.
    pub cancel_stop: RequestId,
    /// Stable candidate removal request.
    pub cancel_remove: RequestId,
}

/// Explicit selection of an immutable revision for a new launch.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    /// Stable mutation identity.
    pub request_id: RequestId,
    /// Retained revision belonging to this workload.
    pub revision: RevisionId,
}

/// Supported declarative workload kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    /// One retained application instance.
    Service,
    /// Finite execution with retained results and a bounded retry policy.
    Job,
}

/// Human-readable resource quantities, normalized before definition comparison.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    /// Number of virtual CPUs.
    pub cpu: u8,
    /// Guest RAM in integral MiB or GiB.
    #[serde(with = "mib")]
    pub memory: u32,
    /// Private writable disk in integral MiB or GiB.
    #[serde(with = "mib")]
    pub writable: u32,
}

impl Default for Resources {
    fn default() -> Self {
        let limits = ResourceLimits::default();
        Self {
            cpu: limits.vcpus,
            memory: limits.memory_mib,
            writable: limits.writable_mib,
        }
    }
}

mod mib {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};

    pub fn serialize<S: Serializer>(value: &u32, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&format!("{value}MiB"))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
        let value = String::deserialize(deserializer)?;
        crate::volume::parse_size(&value)
            .and_then(|size| u32::try_from(size).map_err(std::io::Error::other))
            .map_err(D::Error::custom)
    }
}

mod publications {
    use crate::ports::PublishedPort;
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    pub fn serialize<S: Serializer>(
        ports: &[PublishedPort],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        ports
            .iter()
            .map(|p| format!("{}:{}:{}", p.bind_address, p.host_port, p.guest_port))
            .collect::<Vec<_>>()
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<PublishedPort>, D::Error> {
        Vec::<String>::deserialize(deserializer)?
            .iter()
            .map(|value| value.parse().map_err(D::Error::custom))
            .collect()
    }
}

fn one() -> u16 {
    1
}
fn public_egress() -> EgressPolicy {
    EgressPolicy::Public
}

/// A complete launch definition. It contains no caller-selected host paths.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spec {
    /// Explicit replacement of an unreachable cluster service. Defaults to retention.
    #[serde(default, skip_serializing_if = "FailoverPolicy::is_retain")]
    pub failover: FailoverPolicy,
    /// Optional controller-owned connection scaling policy, independent of the template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<crate::autoscale::Policy>,
    /// Desired retained service replicas, independent of the template.
    #[serde(default = "one")]
    pub replicas: u16,
    /// Application configuration; TOML and JSON retain their flat spelling.
    #[serde(flatten)]
    pub template: Template,
}

impl std::ops::Deref for Spec {
    type Target = Template;
    fn deref(&self) -> &Template {
        &self.template
    }
}
impl std::ops::DerefMut for Spec {
    fn deref_mut(&mut self) -> &mut Template {
        &mut self.template
    }
}

/// Exactly one declared starting environment, resolved before template-backed work queues.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    /// Local image name or registry reference.
    Image(String),
    /// Saved filesystem template name or immutable identity.
    Template(String),
}

impl<'de> Deserialize<'de> for Source {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // Read named fields so nested flattening consumes only the source keys.
        #[derive(Deserialize)]
        struct Fields {
            image: Option<String>,
            template: Option<String>,
        }
        let fields = Fields::deserialize(deserializer)?;
        match (fields.image, fields.template) {
            (Some(image), None) => Ok(Self::Image(image)),
            (None, Some(template)) => Ok(Self::Template(template)),
            _ => Err(serde::de::Error::custom(
                "declare exactly one image or template source",
            )),
        }
    }
}

impl std::fmt::Display for Source {
    fn fmt(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Image(image) => write!(output, "image={image}"),
            Self::Template(template) => write!(output, "template={template}"),
        }
    }
}

/// Service behavior when its worker cannot be reached. Neither choice proves termination.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverPolicy {
    /// Preserve the original execution and reconcile it when the worker reconnects.
    #[default]
    Retain,
    /// Replace stateless capacity while retaining the old owner's cleanup debt.
    /// Both executions may exist until the old worker confirms termination.
    ReplaceUnreachable,
}

impl FailoverPolicy {
    fn is_retain(&self) -> bool {
        *self == Self::Retain
    }
}

/// Immutable application configuration and placement policy, without replica count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    /// All service publications use bounded local HTTP/1.1 when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<Http>,
    /// Shared workspaces required before the application's first execution.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<crate::workspace::MountRequest>,
    /// Fixed private network identity and declared service permissions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<crate::private_network::Attachment>,
    /// Immutable managed values, selected by environment name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: crate::domain::SecretBindings,
    /// Select enrolled workers explicitly; omitted declarations remain local.
    #[serde(default, skip_serializing_if = "Placement::is_local")]
    pub placement: Placement,
    /// Finite job policy, valid only for job declarations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<crate::job::Settings>,
    /// Service replacement policy, independent of application restart policy.
    #[serde(default)]
    pub update: UpdateSettings,
    /// Optional application readiness check, gating new published connections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<cell_protocol::ReadinessProbe>,
    /// Stable operator name of the declaration, separate from its instance name.
    pub name: String,
    /// Services are the first supported kind.
    pub kind: Kind,
    /// Exactly one image or reusable filesystem-template selection.
    #[serde(flatten)]
    pub source: Source,
    /// Explicit automatic instance restart policy; manual stops remain durable.
    #[serde(default)]
    pub restart: crate::restart::Policy,
    /// Automatic acquisition policy for this revision's first launch.
    #[serde(default)]
    pub pull: PullPolicy,
    /// Explicit application command, or image defaults when empty.
    #[serde(default)]
    pub command: Vec<String>,
    /// Explicit entrypoint override, including an empty string to clear it.
    #[serde(default)]
    pub entrypoint: Option<String>,
    /// Environment overrides applied over image defaults.
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    /// Optional absolute directory inside the image.
    #[serde(default)]
    pub working_directory: Option<String>,
    /// Optional image-local user selection.
    #[serde(default)]
    pub user: Option<String>,
    /// Application stop signal override.
    #[serde(default)]
    pub stop_signal: Option<cell_protocol::StopSignal>,
    /// Node TCP publications, using the same syntax as `run -p`.
    #[serde(default, with = "publications")]
    pub publish: Vec<PublishedPort>,
    /// Existing named local volumes, pinned before acquisition.
    #[serde(default)]
    pub mounts: Vec<MountRequest>,
    /// Matches the ordinary CLI's public default, independent of client environment.
    #[serde(default = "public_egress")]
    pub egress: EgressPolicy,
    /// VM and private disk limits.
    #[serde(default)]
    pub resources: Resources,
}

impl Spec {
    /// Validate count and template before admission or side effects.
    pub fn validate(&self) -> io::Result<()> {
        if self.failover == FailoverPolicy::ReplaceUnreachable
            && (self.kind != Kind::Service || !matches!(self.placement, Placement::Cluster { .. }))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "replace_unreachable failover requires a cluster service",
            ));
        }
        if let Some(policy) = &self.autoscale {
            policy.validate(&self.template)?;
            if self.replicas < policy.min_replicas || self.replicas > policy.max_replicas {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "initial replicas must lie within autoscale bounds",
                ));
            }
        }
        if self.kind == Kind::Job && self.replicas != 1 {
            return Err(io::Error::other("finite jobs require exactly one replica"));
        }
        if self.replicas > MAX_REPLICAS {
            return Err(io::Error::other("service replicas must be 0..16"));
        }
        if self.replicas > 1 && self.template.has_exclusive_storage() {
            return Err(io::Error::other(
                "exclusive volumes and workspace writers permit at most one replica",
            ));
        }
        self.template.validate()
    }
}

impl Template {
    /// HTTP drains allow every dispatched request to reach its bounded response deadline.
    pub(crate) fn effective_update(&self) -> UpdateSettings {
        let mut settings = self.update.clone();
        if let Some(http) = &self.http {
            settings.drain_timeout_ms = settings
                .drain_timeout_ms
                .max(http.upstream_timeout_ms + http.response_timeout_ms + 1000);
        }
        settings
    }
    /// Exclusive disks and workspace writers cannot overlap service attempts.
    pub(crate) fn has_exclusive_storage(&self) -> bool {
        !self.mounts.is_empty()
            || self
                .workspaces
                .iter()
                .any(|mount| mount.access == crate::workspace::Access::ReadWrite)
    }
    /// Validate the declaration at the CLI and API boundaries before persistence.
    pub fn validate(&self) -> io::Result<()> {
        if let Some(http) = &self.http {
            http.validate()?;
            if self.kind != Kind::Service
                || !self.placement.is_local()
                || self.publish.is_empty()
                || self
                    .publish
                    .iter()
                    .any(|port| !port.bind_address.is_loopback())
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "HTTP publications require a local service with loopback bindings",
                ));
            }
        }
        if let Placement::Cluster { labels } = &self.placement {
            crate::node::validate_labels(labels)?;
            if !self.restart.is_never() {
                return Err(io::Error::other(
                    "cluster placement requires no automatic instance restart",
                ));
            }
        }
        match self.kind {
            Kind::Service if self.job.is_some() => {
                return Err(io::Error::other("job settings require kind = 'job'"));
            }
            Kind::Job => {
                self.job.clone().unwrap_or_default().validate()?;
                if !self.restart.is_never()
                    || !self.publish.is_empty()
                    || self.readiness.is_some()
                    || self.update != UpdateSettings::default()
                {
                    return Err(io::Error::other(
                        "jobs use [job] retry settings and cannot declare service restart, publication, readiness, or update policies",
                    ));
                }
            }
            Kind::Service => {}
        }
        if !(100..=600_000).contains(&self.update.ready_timeout_ms)
            || self.update.drain_timeout_ms > 300_000
        {
            return Err(io::Error::other(
                "update readiness deadline must be 100..600000 ms and drain deadline 0..300000 ms",
            ));
        }
        if self.name.parse::<WorkloadId>().is_ok() {
            return Err(io::Error::other(
                "workload names cannot be UUIDs; UUID selectors identify workloads",
            ));
        }
        match &self.source {
            Source::Image(image)
                if image.is_empty() || image.len() > 4096 || image.contains(['\0', '\r', '\n']) =>
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "invalid workload image reference",
                ));
            }
            Source::Template(template) => {
                crate::domain::validate_instance_selector(template)?;
                if !matches!(self.placement, Placement::Local) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "filesystem templates require local placement; remote placement requires an image",
                    ));
                }
            }
            Source::Image(_) => {}
        }
        self.run_for_name(self.name.clone()).validate()
    }

    /// Translate a revision into the existing durable run model.
    pub(crate) fn run(&self, revision: RevisionId) -> RunSpec {
        self.run_for_name(format!("wl-{revision}"))
    }

    fn run_for_name(&self, name: String) -> RunSpec {
        let (image, template) = match &self.source {
            Source::Image(image) => (image.clone(), None),
            Source::Template(template) => (String::new(), Some(template.clone())),
        };
        RunSpec {
            template,
            workspaces: self.workspaces.clone(),
            private_network: self.private_network.clone(),
            secret_environment: self.secret_environment.clone(),
            readiness: self.readiness.clone(),
            restart: self.restart,
            name,
            image,
            pull_policy: self.pull,
            auto_remove: false,
            mounts: self.mounts.clone(),
            egress: self.egress,
            published_ports: self.publish.clone(),
            argv: self.command.clone(),
            entrypoint: self.entrypoint.clone(),
            environment: self.environment.clone(),
            working_directory: self.working_directory.clone(),
            user: self.user.clone(),
            stop_signal: self.stop_signal,
            resources: ResourceLimits {
                vcpus: self.resources.cpu,
                memory_mib: self.resources.memory,
                writable_mib: self.resources.writable,
            },
        }
    }
}

/// Placement policy is revision input; an accepted instance keeps its node.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum Placement {
    /// Use the standalone controller's local execution runtime.
    #[default]
    Local,
    /// Spread allocations across matching enrolled online workers.
    Cluster {
        /// Exact operator label requirements.
        #[serde(default)]
        labels: BTreeMap<String, String>,
    },
}

impl Placement {
    fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }
}

/// Idempotent declaration submission. The daemon never reads the client's TOML path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    /// Stable identity across lost-response retries.
    pub request_id: RequestId,
    /// Parsed, normalized definition.
    pub spec: Spec,
}

/// Idempotent declaration removal, including a launch still acquiring an image.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Stable identity across retries and subsequent name reuse.
    pub request_id: RequestId,
}

/// Controller progress, distinct from the bound instance's observed state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    /// Definition and child request identity are committed, before instance binding.
    Pending,
    /// The first run has committed this instance. Reapply never creates a second one.
    Bound {
        /// Immutable application instance identity.
        instance: InstanceId,
    },
    /// Acquisition or initial validation failed before an instance was created.
    Failed {
        /// Bounded diagnostic retained for inspection.
        reason: String,
    },
    /// Withdraw and drain traffic before stopping a scaled-down incarnation.
    Retiring {
        /// Stable stop operation after drain.
        stop: RequestId,
        /// Stable resource removal operation.
        remove: RequestId,
        /// Drain policy fixed when this incarnation is selected for retirement.
        drain_timeout_ms: u64,
        /// Start the drain clock only after withdrawal is acknowledged.
        phase: RetirementPhase,
    },
    /// Cancellation, stop, and removal converge using these stable child requests.
    Deleting {
        /// Idempotent stop child identity.
        stop: RequestId,
        /// Idempotent removal child identity.
        remove: RequestId,
    },
    /// All application resources are confirmed removed; identity remains as a tombstone.
    Removed,
}

/// Withdrawal and draining survive independently across controller recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetirementPhase {
    /// New connections may still have captured the retiring attempt.
    Withdrawing,
    /// No new connection can select this incarnation or its rollout launches.
    Draining {
        /// Boot-relative deadline retained after acknowledgement.
        deadline: crate::restart::BootTime,
    },
}

/// Declarative identity and its current immutable revision.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workload {
    /// Explicit replacement of an unreachable cluster service. Defaults to retention.
    #[serde(default, skip_serializing_if = "FailoverPolicy::is_retain")]
    pub failover: FailoverPolicy,
    /// Accepted desired configuration generation.
    #[serde(default = "initial_generation")]
    pub generation: u64,
    /// Accepted template operation; count changes preserve it.
    #[serde(default = "initial_generation")]
    pub template_generation: u64,
    /// Replacement policy for the current template operation, including rollback.
    #[serde(default)]
    pub update: UpdateSettings,
    /// Current finite run, absent for services.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<crate::domain::JobRunId>,
    /// Uniform replica records, each with independent execution ownership.
    pub replicas: Vec<Replica>,
    /// Desired instance count, independent of the application template revision.
    pub desired_replicas: u16,
    /// New declarations own publications independently of their VM. Legacy
    /// declarations keep their original supervisor ownership until migration.
    #[serde(default, skip_serializing_if = "is_false")]
    pub managed_publications: bool,
    /// Independent of application instance and VM attempt identities.
    pub id: WorkloadId,
    /// Operator-selected name, retained in tombstones after name release.
    pub name: String,
    /// Immutable definition selected for reconciliation.
    pub revision: RevisionId,
    /// Durable declaration lifecycle.
    pub state: Lifecycle,
}

/// Declaration lifecycle, independent of replica acquisition and VM observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Lifecycle {
    /// Desired configuration may be reconciled.
    Active,
    /// Every replica and owned listener must be removed before name release.
    Deleting,
    /// Name released after confirmed owned-resource cleanup.
    Removed,
}

/// One durable service replica or the single allocation of a finite job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    /// Uncertain old execution retained after automatic stateless replacement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<crate::failure::Retirement>,
    /// Template operation currently served or selected for initial acquisition.
    #[serde(default = "initial_generation")]
    pub generation: u64,
    /// Incarnation identity, never reused after retirement.
    pub id: ReplicaId,
    /// Display order within the declaration; identity does not depend on this number.
    pub ordinal: u16,
    /// Current serving launch, distinct from the application template.
    pub run_request: RequestId,
    /// Current serving application template.
    pub revision: RevisionId,
    /// Acquisition, binding, or retirement lifecycle of this replica.
    pub state: State,
    /// Admission or capability wait, separate from a terminal launch failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,
    /// Current or last revision transition of this replica.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<Rollout>,
}

impl Replica {
    /// Include every launch that may still own execution during promotion or cancellation.
    pub(crate) fn retirement_launches(&self) -> Vec<(RequestId, RequestId, RequestId)> {
        let (stop, remove) = match self.state {
            State::Retiring { stop, remove, .. } | State::Deleting { stop, remove } => {
                (stop, remove)
            }
            _ => return Vec::new(),
        };
        let mut result = vec![(self.run_request, stop, remove)];
        if let Some(rollout) = &self.rollout {
            for entry in [
                (rollout.previous.run_request, rollout.stop, rollout.remove),
                (
                    rollout.selection.run_request,
                    rollout.cancel_stop,
                    rollout.cancel_remove,
                ),
            ] {
                if !result.iter().any(|(request, ..)| *request == entry.0) {
                    result.push(entry);
                }
            }
        }
        result
    }
}

impl Workload {
    /// Finite jobs have exactly one retained allocation and reject service scaling.
    pub(crate) fn job_replica(&self) -> Option<&Replica> {
        (self.job.is_some() && self.replicas.len() == 1).then(|| &self.replicas[0])
    }
}

/// Immutable input and durable launch identity. Mutable image tags are never re-resolved on reapply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    /// Workspace identities pinned atomically with declaration acceptance.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<crate::workspace::Mount>,
    /// Revision identity, distinct from image identities.
    pub id: RevisionId,
    /// Owning declaration.
    pub workload: WorkloadId,
    /// Parsed definition with normalized quantities and defaults.
    pub spec: Template,
    /// Legacy original launch used only to recover old image acquisition records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_request: Option<RequestId>,
    /// Storage identities captured atomically with declaration acceptance.
    pub mounts: Vec<crate::volume::Mount>,
}

/// Immutable definition and its accepted source, including historical rollback pins.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionInspection {
    /// Service configuration revision, distinct from a saved filesystem template.
    #[serde(flatten)]
    pub revision: Revision,
    /// Durable source selection shared by this revision's launches.
    pub source: Acquisition,
}

/// Source acquisition owned by a revision, independently of any replica launch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acquisition {
    /// Definition whose process settings are resolved against the selected image.
    pub revision: RevisionId,
    /// Stable acquisition identity, distinct from every VM creation request.
    pub request_id: RequestId,
    /// Durable selection and progress, retained while the declaration owns it.
    pub state: AcquisitionState,
}

/// Image selection never depends on whether a replica still exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AcquisitionState {
    /// Acceptance allocated an identity but no replica has requested acquisition.
    Deferred,
    /// A launch requested acquisition; its source has not been selected yet.
    Queued,
    /// An immutable child operation supplies the image; the alias is no longer read.
    Acquiring {
        /// Original preparation or independently identified registry request.
        source: crate::domain::RunSource,
        /// Last observed child progress.
        stage: crate::domain::RunStage,
    },
    /// Resolved template shared by future replicas, including after scale-to-zero.
    Ready {
        /// Reusable filesystem template pinned at submission, absent for image sources.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        template: Option<uuid::Uuid>,
        /// Immutable image or filesystem-template manifest selection.
        manifest: cell_image::ContentDigest,
        /// Resolved process defaults and pinned storage; each launch changes its name.
        resolved: Box<crate::domain::InstanceSpec>,
    },
    /// Acquisition is terminal; replay and controller recovery cannot retry input.
    Failed {
        /// Bounded acquisition diagnostic.
        reason: String,
    },
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// One acknowledged selection for a service's stable TCP publications.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationTarget {
    /// Immutable definition supplying destination ports.
    pub revision: RevisionId,
    /// Instance selected by the service controller.
    pub instance: InstanceId,
    /// Actual VM attempt, preventing stale routing after retained start.
    pub attempt: crate::domain::AttemptId,
}

/// Independent publication ownership, visible even before image acquisition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "PublicationWire", into = "PublicationWire")]
pub struct Publication {
    /// Boot-relative collection time from the live publisher, absent while recovering.
    pub sampled_at: Option<crate::restart::BootTime>,
    /// HTTP request accounting when this publisher uses explicit HTTP mode.
    pub http: Option<HttpInspection>,
    /// Multi-target route protocol supported by the actual live publisher.
    pub route_set_version: Option<u32>,
    /// Last acknowledged generation; an error can invalidate its target set.
    pub generation: Option<u64>,
    /// Canonical acknowledged membership, including normalized legacy responses.
    pub targets: Vec<PublicationTarget>,
    /// Safe acknowledgement of captured handshakes, absent in older publishers.
    pub route_fencing_version: Option<u32>,
    /// All requested host listeners are held by the publisher.
    pub bound: bool,
    /// Publisher process identity, checked against the current boot.
    pub process: Option<crate::domain::ProcessIdentity>,
    /// Connections using each VM, including in-flight handshakes.
    pub connections: BTreeMap<crate::domain::AttemptId, u32>,
    /// Bounded blocked or recovery diagnostic.
    pub error: Option<String>,
}

// Older APIs supply `target`; it is derived from the canonical set when writing.
#[derive(Serialize, Deserialize)]
struct PublicationWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sampled_at: Option<crate::restart::BootTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    http: Option<HttpInspection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route_set_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    generation: Option<u64>,
    #[serde(default)]
    targets: Option<Vec<PublicationTarget>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    route_fencing_version: Option<u32>,
    bound: bool,
    process: Option<crate::domain::ProcessIdentity>,
    target: Option<PublicationTarget>,
    connections: BTreeMap<crate::domain::AttemptId, u32>,
    error: Option<String>,
}

impl From<PublicationWire> for Publication {
    fn from(wire: PublicationWire) -> Self {
        Self {
            sampled_at: wire.sampled_at,
            http: wire.http,
            targets: wire
                .targets
                .unwrap_or_else(|| wire.target.into_iter().collect()),
            route_set_version: wire.route_set_version,
            generation: wire.generation,
            route_fencing_version: wire.route_fencing_version,
            bound: wire.bound,
            process: wire.process,
            connections: wire.connections,
            error: wire.error,
        }
    }
}

impl From<Publication> for PublicationWire {
    fn from(value: Publication) -> Self {
        let target = match value.targets.as_slice() {
            [target] => Some(target.clone()),
            _ => None,
        };
        Self {
            sampled_at: value.sampled_at,
            http: value.http,
            target,
            targets: Some(value.targets),
            route_set_version: value.route_set_version,
            generation: value.generation,
            route_fencing_version: value.route_fencing_version,
            bound: value.bound,
            process: value.process,
            connections: value.connections,
            error: value.error,
        }
    }
}

/// Declaration status plus authoritative launch and instance observations.
#[derive(Serialize, Deserialize)]
pub struct Inspection {
    /// Current scaling policy and demand, absent when automatic scaling is disabled.
    #[serde(default)]
    pub autoscale: Option<crate::autoscale::Inspection>,
    /// Desired revision's acquisition, even when it has no running replica.
    pub source: Acquisition,
    /// Every replica's current execution and candidate, without a primary replica.
    pub replicas: Vec<ReplicaInspection>,
    /// Current job run and its durable result or uncertainty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<crate::job::Run>,
    /// Original finite run selected by a mutation receipt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_submission: Option<crate::job::Run>,
    /// Original selection of a deployment/rollback response, absent for generic inspection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<DesiredSelection>,
    /// Candidate, or replacement after promotion, when a rollout has created it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<Instance>,
    /// Stable listener ownership, absent for legacy or unpublished services.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<Publication>,
    /// Declaration identity and lifecycle.
    pub workload: Workload,
    /// Immutable configuration and child request.
    pub revision: Revision,
    /// Pending acquisition, if it has been admitted and has not created an instance.
    pub acquisition: Option<Acquisition>,
    /// Current retained instance, including stopped and removed outcomes.
    pub instance: Option<Instance>,
}

/// Authoritative observations for one replica's independently owned launches.
#[derive(Serialize, Deserialize)]
pub struct ReplicaInspection {
    /// Durable replica lifecycle and rollout.
    pub replica: Replica,
    /// Source pinned by the serving revision, also retained during a rollout.
    pub source: Acquisition,
    /// Its serving retained instance, if creation completed.
    pub instance: Option<Instance>,
    /// Its revision candidate, if creation completed.
    pub candidate: Option<Instance>,
    /// Pending serving or candidate acquisition.
    pub acquisition: Option<Acquisition>,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;
#[cfg(target_os = "linux")]
pub(crate) mod sources;
#[cfg(target_os = "linux")]
pub(crate) mod updates;

#[cfg(test)]
mod publication_tests {
    use super::*;

    #[test]
    fn legacy_api_membership_is_normalized_and_single_target_alias_is_derived()
    -> Result<(), serde_json::Error> {
        let first = PublicationTarget {
            revision: RevisionId::new(),
            instance: InstanceId::new(),
            attempt: crate::domain::AttemptId::new(),
        };
        let legacy = serde_json::json!({"route_fencing_version":1,"bound":true,"process":null,"target":first,"connections":{},"error":null});
        let mut publication: Publication = serde_json::from_value(legacy)?;
        assert_eq!(publication.targets, vec![first.clone()]);
        assert_eq!(
            serde_json::to_value(&publication)?["target"],
            serde_json::to_value(&first)?
        );
        publication.targets.push(PublicationTarget {
            instance: InstanceId::new(),
            attempt: crate::domain::AttemptId::new(),
            ..first
        });
        let wire = serde_json::to_value(&publication)?;
        assert!(wire["target"].is_null());
        assert_eq!(wire["targets"].as_array().map(Vec::len), Some(2));
        assert_eq!(serde_json::from_value::<Publication>(wire)?, publication);
        Ok(())
    }
}

#[cfg(test)]
mod source_tests {
    use super::*;

    #[test]
    fn test_template_services_accept_local_autoscaling_and_reject_remote_placement()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"workers", "kind":"service", "template":"python", "egress":"none",
            "readiness":{"kind":"file", "path":"/tmp/ready"},
            "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}
        }))?;
        spec.validate()?;
        spec.template.placement = Placement::Cluster {
            labels: BTreeMap::new(),
        };
        assert!(spec.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_declarations_accept_one_source_and_reject_unknown_or_conflicting_fields()
    -> Result<(), serde_json::Error> {
        for source in [
            serde_json::json!({"image":"cached"}),
            serde_json::json!({"template":"python"}),
        ] {
            let mut value =
                serde_json::json!({"name":"job","kind":"job","egress":"none","replicas":1});
            let fields = value.as_object_mut().ok_or_else(|| {
                <serde_json::Error as serde::de::Error>::custom("expected object")
            })?;
            fields.extend(source.as_object().cloned().unwrap_or_default());
            let spec: Spec = serde_json::from_value(value.clone())?;
            assert!(spec.validate().is_ok());
            assert_eq!(
                serde_json::from_value::<Spec>(serde_json::to_value(&spec)?)?,
                spec
            );
            value["typo"] = serde_json::json!(true);
            assert!(serde_json::from_value::<Spec>(value).is_err());
        }
        for source in [
            serde_json::json!({}),
            serde_json::json!({"image":"cached","template":"python"}),
        ] {
            let mut fields = source.as_object().cloned().unwrap_or_default();
            fields.insert("name".into(), serde_json::json!("job"));
            fields.insert("kind".into(), serde_json::json!("job"));
            assert!(serde_json::from_value::<Spec>(serde_json::Value::Object(fields)).is_err());
        }
        Ok(())
    }
}
