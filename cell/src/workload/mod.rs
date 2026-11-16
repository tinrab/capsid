use std::{
    collections::BTreeMap,
    fmt::{Display, Formatter},
    io,
    ops::{Deref, DerefMut},
};

use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, Instance, InstanceId, InstanceSpec, Isolation, JobRunId, ProcessIdentity,
        PullPolicy, ReplicaId, RequestId, ResourceLimits, RevisionId, RunSource, RunSpec, RunStage,
        Runtime, SecretBindings, WorkloadId,
    },
    drain::Migration,
    egress::EgressPolicy,
    failure::Retirement,
    guest::Budget,
    job::{Run, Settings},
    ledger::Binding,
    node,
    ports::PublishedPort,
    private_network::Attachment,
    restart::BootTime,
    volume::MountRequest,
    workspace::{Access, Mount},
};

mod http;

pub use http::{Http, HttpInspection};

pub const MAX_WORKLOADS: usize = 128;

pub const MAX_REPLICAS: u16 = 16;

pub(crate) const MAX_OWNED_REPLICAS: usize = 64;

fn initial_generation() -> u64 {
    1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DesiredSelection {
    pub revision: RevisionId,

    pub replicas: u16,

    pub generation: u64,

    pub template_generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScaleRequest {
    pub request_id: RequestId,

    pub replicas: u16,
}

pub(crate) fn same_bindings(left: &[PublishedPort], right: &[PublishedPort]) -> bool {
    left.len() == right.len()
        && left.iter().all(|binding| {
            right.iter().any(|other| {
                binding.bind_address == other.bind_address && binding.host_port == other.host_port
            })
        })
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpdateStrategy {
    #[default]
    Rolling,

    StopBeforeStart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct UpdateSettings {
    pub strategy: UpdateStrategy,

    pub ready_timeout_ms: u64,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub revision: RevisionId,

    pub run_request: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UpdatePhase {
    Preparing { blocked: Option<String> },

    Starting { deadline: BootTime },

    Switching,

    Draining { deadline: BootTime },

    Retiring,

    Aborting { reason: String },

    Succeeded,

    Failed { reason: String },
}

impl UpdatePhase {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Rollout {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<Migration>,

    #[serde(default = "initial_generation")]
    pub generation: u64,

    #[serde(default)]
    pub previous_generation: u64,

    pub selection: Selection,

    pub previous: Selection,

    pub previous_instance: InstanceId,

    pub settings: UpdateSettings,

    pub phase: UpdatePhase,

    pub stop: RequestId,

    pub remove: RequestId,

    pub cancel_stop: RequestId,

    pub cancel_remove: RequestId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub request_id: RequestId,

    pub revision: RevisionId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Service,

    Job,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Resources {
    pub cpu: u8,

    #[serde(with = "mib")]
    pub memory: u32,

    #[serde(with = "mib")]
    pub writable: u32,

    #[serde(default)]
    pub gpus: u8,
}

impl Default for Resources {
    fn default() -> Self {
        let limits = ResourceLimits::default();
        Self {
            cpu: limits.vcpus,
            memory: limits.memory_mib,
            writable: limits.writable_mib,
            gpus: limits.gpus,
        }
    }
}

pub(crate) mod mib {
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
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    use crate::ports::PublishedPort;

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spec {
    #[serde(default, skip_serializing_if = "FailoverPolicy::is_retain")]
    pub failover: FailoverPolicy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<crate::autoscale::Policy>,

    #[serde(default = "one")]
    pub replicas: u16,

    #[serde(flatten)]
    pub template: Template,
}

impl Deref for Spec {
    type Target = Template;

    fn deref(&self) -> &Template {
        &self.template
    }
}

impl DerefMut for Spec {
    fn deref_mut(&mut self) -> &mut Template {
        &mut self.template
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Image(String),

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

impl Display for Source {
    fn fmt(&self, output: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Image(image) => write!(output, "image={image}"),
            Self::Template(template) => write!(output, "template={template}"),
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverPolicy {
    #[default]
    Retain,

    ReplaceUnreachable,
}

impl FailoverPolicy {
    fn is_retain(&self) -> bool {
        *self == Self::Retain
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<Http>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<crate::workspace::MountRequest>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_network: Option<Attachment>,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub secret_environment: SecretBindings,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledgers: Vec<Binding>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub children: Option<Budget>,

    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub events: bool,

    #[serde(default, skip_serializing_if = "Placement::is_local")]
    pub placement: Placement,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<Settings>,

    #[serde(default)]
    pub update: UpdateSettings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<cell_protocol::ReadinessProbe>,

    pub name: String,

    pub kind: Kind,

    #[serde(flatten)]
    pub source: Source,

    #[serde(default)]
    pub restart: crate::restart::Policy,

    #[serde(default)]
    pub pull: PullPolicy,

    #[serde(default)]
    pub command: Vec<String>,

    #[serde(default)]
    pub entrypoint: Option<String>,

    #[serde(default)]
    pub environment: BTreeMap<String, String>,

    #[serde(default)]
    pub working_directory: Option<String>,

    #[serde(default)]
    pub user: Option<String>,

    #[serde(default)]
    pub stop_signal: Option<cell_protocol::StopSignal>,

    #[serde(default, with = "publications")]
    pub publish: Vec<PublishedPort>,

    #[serde(default)]
    pub mounts: Vec<MountRequest>,

    #[serde(default = "public_egress")]
    pub egress: EgressPolicy,

    #[serde(default)]
    pub resources: Resources,

    #[serde(default)]
    pub runtime: Runtime,

    #[serde(default)]
    pub isolation: Isolation,
}

impl Spec {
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
    pub(crate) fn effective_update(&self) -> UpdateSettings {
        let mut settings = self.update.clone();
        if let Some(http) = &self.http {
            settings.drain_timeout_ms = settings
                .drain_timeout_ms
                .max(http.upstream_timeout_ms + http.response_timeout_ms + 1000);
        }
        settings
    }

    pub(crate) fn has_exclusive_storage(&self) -> bool {
        !self.mounts.is_empty()
            || self
                .workspaces
                .iter()
                .any(|mount| mount.access == Access::ReadWrite)
    }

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
            node::validate_labels(labels)?;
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
            ledgers: self.ledgers.clone(),
            children: self.children.clone(),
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
                gpus: self.resources.gpus,
            },
            runtime: self.runtime,
            isolation: self.isolation,
        }
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum Placement {
    #[default]
    Local,

    Cluster {
        #[serde(default)]
        labels: BTreeMap<String, String>,
    },
}

impl Placement {
    fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum State {
    Pending,

    Bound {
        instance: InstanceId,
    },

    Failed {
        reason: String,
    },

    Retiring {
        stop: RequestId,

        remove: RequestId,

        drain_timeout_ms: u64,

        phase: RetirementPhase,
    },

    Deleting {
        stop: RequestId,

        remove: RequestId,
    },

    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetirementPhase {
    Withdrawing,

    Draining { deadline: BootTime },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workload {
    #[serde(default, skip_serializing_if = "FailoverPolicy::is_retain")]
    pub failover: FailoverPolicy,

    #[serde(default = "initial_generation")]
    pub generation: u64,

    #[serde(default = "initial_generation")]
    pub template_generation: u64,

    #[serde(default)]
    pub update: UpdateSettings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobRunId>,

    pub replicas: Vec<Replica>,

    pub desired_replicas: u16,

    pub id: WorkloadId,

    pub name: String,

    pub revision: RevisionId,

    pub state: Lifecycle,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Lifecycle {
    Active,

    Deleting,

    Removed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Retirement>,

    #[serde(default = "initial_generation")]
    pub generation: u64,

    pub id: ReplicaId,

    pub ordinal: u16,

    pub run_request: RequestId,

    pub revision: RevisionId,

    pub state: State,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<Rollout>,
}

impl Replica {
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
    pub fn replica_environment(&self, replica: &Replica) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("CELL_WORKLOAD".to_owned(), self.name.clone()),
            (
                "CELL_REPLICA".to_owned(),
                format!("{}-{}", self.name, replica.ordinal),
            ),
            (
                "CELL_REPLICA_ORDINAL".to_owned(),
                replica.ordinal.to_string(),
            ),
        ])
    }

    pub fn managed_publications(&self) -> bool {
        self.job.is_none()
    }

    pub(crate) fn job_replica(&self) -> Option<&Replica> {
        (self.job.is_some() && self.replicas.len() == 1).then(|| &self.replicas[0])
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<Mount>,

    pub id: RevisionId,

    pub workload: WorkloadId,

    pub spec: Template,

    pub mounts: Vec<crate::volume::Mount>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RevisionInspection {
    #[serde(flatten)]
    pub revision: Revision,

    pub source: Acquisition,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Acquisition {
    pub revision: RevisionId,

    pub request_id: RequestId,

    pub state: AcquisitionState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum AcquisitionState {
    Deferred,

    Queued,

    Acquiring {
        source: RunSource,

        stage: RunStage,
    },

    Ready {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        template: Option<uuid::Uuid>,

        manifest: cell_image::ContentDigest,

        resolved: Box<InstanceSpec>,
    },

    Failed {
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationTarget {
    pub revision: RevisionId,

    pub instance: InstanceId,

    pub attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Publication {
    pub sampled_at: Option<BootTime>,

    pub http: Option<HttpInspection>,

    pub generation: Option<u64>,

    pub targets: Vec<PublicationTarget>,

    pub bound: bool,

    pub process: Option<ProcessIdentity>,

    pub connections: BTreeMap<AttemptId, u32>,

    pub error: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    #[serde(default)]
    pub autoscale: Option<crate::autoscale::Inspection>,

    pub source: Acquisition,

    pub replicas: Vec<ReplicaInspection>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<Run>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_submission: Option<Run>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submission: Option<DesiredSelection>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<Instance>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication: Option<Publication>,

    pub workload: Workload,

    pub revision: Revision,

    pub acquisition: Option<Acquisition>,

    pub instance: Option<Instance>,
}

#[derive(Serialize, Deserialize)]
pub struct ReplicaInspection {
    pub replica: Replica,

    pub source: Acquisition,

    pub instance: Option<Instance>,

    pub candidate: Option<Instance>,

    pub acquisition: Option<Acquisition>,
}

#[cfg(target_os = "linux")]
pub(crate) mod runtime;
#[cfg(target_os = "linux")]
pub(crate) mod sources;
#[cfg(target_os = "linux")]
pub(crate) mod updates;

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
