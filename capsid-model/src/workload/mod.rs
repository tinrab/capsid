mod action;
mod disruption;
mod inspection;
mod plan;
mod rollout;

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{is_default, named_enum, one};
use serde::{Deserialize, Serialize};

pub use self::{
    action::{ActionRequest, ActionSpec, ActionStarted, ActionStatusQuery, MAX_ACTIONS},
    disruption::{Allowance, BUDGET_REASON, Budget},
    inspection::{
        Acquisition, AcquisitionState, Inspection, ReplicaInspection, RevisionInspection,
    },
    plan::{Action, Change, DeployPlan, Expectation, PlanRequest, PlannedReplica, changed_paths},
    rollout::{
        Migration, PromoteRequest, Revert, RollbackRequest, Rollout, Selection, TrafficRequest,
        UpdatePhase, UpdateSettings, UpdateState, UpdateStatus, UpdateStrategy,
    },
};
use crate::{
    InstanceId, JobRunId, Launch, Name, NodeId, ProjectId, ReplicaId, RequestId, RevisionId,
    RunSpec, Validate, VolumeMount, WorkloadId, WorkspaceMount,
    access::Principal,
    autoscale,
    error::{Error, Result},
    failure::Retirement,
    job::{Settings, schedule},
    placement::{Blocked, Rules},
    publication::Http,
    time::BootTime,
    volume::{Claim, Owner},
};

pub const MAX_WORKLOADS: usize = 128;

pub const MAX_REPLICAS: u16 = 16;

// The workers one system workload covers.
pub const MAX_SYSTEM_REPLICAS: u16 = 64;

pub const MAX_CLAIMS: usize = 4;

// The variables each replica's environment names it with.
pub const WORKLOAD_ENVIRONMENT: &str = "CAPSID_WORKLOAD";

pub const REPLICA_ENVIRONMENT: &str = "CAPSID_REPLICA";

pub const REPLICA_ORDINAL_ENVIRONMENT: &str = "CAPSID_REPLICA_ORDINAL";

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Service,

    Job,

    // One replica on every worker its placement rules cover.
    System,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Spec {
    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<autoscale::Policy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disruption: Option<Budget>,

    #[serde(default = "one")]
    pub replicas: u16,

    #[serde(flatten)]
    pub template: Template,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailoverPolicy {
    #[default]
    Retain,

    ReplaceUnreachable,
}

// The flattened launch takes its own fields; what is left over is unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub name: String,

    pub kind: Kind,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<Http>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub placement: Placement,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<Settings>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub update: UpdateSettings,

    // One volume for each replica and claim, which makes the workload
    // stateful.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub volumes: BTreeMap<Name, Claim>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub ordering: Ordering,

    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub actions: BTreeMap<Name, ActionSpec>,

    #[serde(flatten)]
    pub launch: Launch,
}

// How the replicas of a stateful workload start and stop. Ordered starts
// ordinal N once N - 1 is ready, and stops and updates the highest first.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ordering {
    #[default]
    Ordered,

    Parallel,
}

impl Validate for Spec {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        if self.failover == FailoverPolicy::ReplaceUnreachable
            && (self.template.kind != Kind::Service
                || !matches!(self.template.placement, Placement::Cluster { .. }))
        {
            return Err(Error::invalid(
                "replace_unreachable failover requires a cluster service",
            ));
        }

        if let Some(policy) = &self.autoscale {
            self.template.validate_autoscale(policy)?;
            if self.replicas < policy.min_replicas || self.replicas > policy.max_replicas {
                return Err(Error::invalid(
                    "initial replicas must lie within autoscale bounds",
                ));
            }
        }

        if let Some(budget) = self.disruption {
            if self.template.kind == Kind::Job {
                return Err(Error::invalid("jobs take no disruption budget"));
            }

            budget.validate()?;
        }

        if self.template.kind == Kind::Job && self.replicas != 1 {
            return Err(Error::invalid("finite jobs require exactly one replica"));
        }

        if self.template.kind == Kind::System && (self.replicas != 1 || self.autoscale.is_some()) {
            return Err(Error::invalid(
                "a system workload runs one replica on each worker it covers; leave replicas and autoscale unset",
            ));
        }

        if self.replicas > MAX_REPLICAS {
            return Err(Error::invalid("service replicas must be 0..16"));
        }

        if self.replicas > 1 && self.template.launch.has_exclusive_storage() {
            return Err(Error::invalid(
                "exclusive volumes and workspace writers permit at most one replica",
            ));
        }
        self.template.validate()
    }
}

impl Template {
    pub fn validate_autoscale(&self, policy: &autoscale::Policy) -> Result<()> {
        policy.validate()?;
        if policy.max_replicas > MAX_REPLICAS {
            return Err(Error::invalid(autoscale::REPLICA_BOUNDS));
        }

        if matches!(policy.source, autoscale::Source::Http { .. }) != self.http.is_some() {
            return Err(Error::invalid(
                "HTTP autoscaling requires HTTP publications; HTTP publications cannot use TCP or application queue demand",
            ));
        }

        if self.kind != Kind::Service
            || !self.placement.is_local()
            || matches!(policy.source, autoscale::Source::Connections { .. })
                && self.launch.published_ports.is_empty()
            || self.launch.has_exclusive_storage()
            || self.stateful()
        {
            return Err(Error::invalid(
                "autoscaling requires a local service without exclusive storage or volume claims; connection policies also require managed TCP publications",
            ));
        }
        Ok(())
    }

    // A stateful replica's new revision mounts the volumes its old one holds,
    // so it replaces one replica at a time and stops it first.
    pub fn effective_update(&self) -> UpdateSettings {
        let mut settings = self.update.clone();
        if let Some(http) = &self.http {
            settings.drain_timeout_ms = settings
                .drain_timeout_ms
                .max(http.upstream_timeout_ms + http.response_timeout_ms + 1000);
        }

        if self.stateful() {
            settings.strategy = UpdateStrategy::StopBeforeStart;
            settings.max_parallel = 1;
        }

        // A system replica's new revision runs on the same worker, which may
        // have room for one of them only; `max_parallel` still applies.
        if self.kind == Kind::System {
            settings.strategy = UpdateStrategy::StopBeforeStart;
        }
        settings
    }

    fn validate_system(&self) -> Result<()> {
        let Placement::Cluster(rules) = &self.placement else {
            return Err(Error::invalid(
                "a system workload needs placement mode = 'cluster'",
            ));
        };
        if !rules.prefer.is_empty()
            || rules.spread.is_some()
            || rules.max_per_worker.is_some()
            || !rules.avoid.is_empty()
        {
            return Err(Error::invalid(
                "a system workload's placement takes labels and tolerate only",
            ));
        }

        if self.http.is_some()
            || self.stateful()
            || !self.launch.published_ports.is_empty()
            || self.launch.has_exclusive_storage()
        {
            return Err(Error::invalid(
                "a system workload has no [http], volumes, published ports, or exclusive storage",
            ));
        }
        Ok(())
    }

    pub fn stateful(&self) -> bool {
        !self.volumes.is_empty()
    }

    // Whether replicas start one after another and stop from the highest.
    pub fn ordered(&self) -> bool {
        self.stateful() && self.ordering == Ordering::Ordered
    }

    // The owners of the volumes a replica with `ordinal` mounts, with their
    // claims.
    pub fn claims(&self, ordinal: u16) -> Result<Vec<(Owner, &Claim)>> {
        let workload = Name::create(self.name.clone())?;
        Ok(self
            .volumes
            .iter()
            .map(|(claim, spec)| {
                let owner = Owner {
                    workload: workload.clone(),
                    claim: claim.clone(),
                    ordinal,
                };
                (owner, spec)
            })
            .collect())
    }

    fn validate_claims(&self) -> Result<()> {
        if self.volumes.is_empty() {
            if self.ordering != Ordering::default() {
                return Err(Error::invalid(
                    "ordering applies only to stateful workloads",
                ));
            }
            return Ok(());
        }

        if self.kind != Kind::Service {
            return Err(Error::invalid(
                "only a service can declare [volumes]; a job mounts named volumes",
            ));
        }

        if self.volumes.len() > MAX_CLAIMS {
            return Err(Error::invalid(
                "a stateful workload declares at most 4 volume claims",
            ));
        }

        let mut targets: Vec<&str> = self
            .launch
            .mounts
            .iter()
            .map(|mount| mount.target.as_str())
            .chain(
                self.launch
                    .workspaces
                    .iter()
                    .map(|mount| mount.target.as_str()),
            )
            .collect();
        for (owner, claim) in self.claims(MAX_REPLICAS - 1)? {
            claim.validate()?;
            claim
                .volume(owner.volume_name()?, self.launch.runtime)
                .validate()?;
            targets.push(&claim.path);
        }

        let mut seen = BTreeSet::new();
        if targets.iter().any(|target| !seen.insert(*target)) {
            return Err(Error::invalid(
                "volume claims, volumes, and workspaces need distinct mount paths",
            ));
        }
        Ok(())
    }

    pub fn run(&self, revision: RevisionId) -> RunSpec {
        self.run_for_name(Name::workload_run(revision.as_uuid()))
    }

    fn run_for_name(&self, name: Name) -> RunSpec {
        RunSpec {
            name,
            auto_remove: false,
            tolerate: Default::default(),
            launch: self.launch.clone(),
        }
    }
}

impl Validate for Template {
    type Error = Error;

    fn validate(&self) -> Result<()> {
        let launch = &self.launch;
        if let Some(http) = &self.http {
            http.validate()?;
            if self.kind != Kind::Service
                || !self.placement.is_local()
                || launch.published_ports.is_empty()
                || launch
                    .published_ports
                    .iter()
                    .any(|port| !port.bind_address.is_loopback())
            {
                return Err(Error::invalid(
                    "HTTP publications require a local service with loopback bindings",
                ));
            }
        }

        match self.kind {
            Kind::Service | Kind::System if self.job.is_some() => {
                return Err(Error::invalid("job settings require kind = 'job'"));
            }
            Kind::Job => {
                self.job.clone().unwrap_or_default().validate()?;
                if !launch.restart.is_never()
                    || !launch.published_ports.is_empty()
                    || launch.readiness.is_some()
                    || launch.liveness.is_some()
                    || self.update != UpdateSettings::default()
                {
                    return Err(Error::invalid(
                        "jobs use [job] retry settings and cannot declare service restart, publication, readiness, liveness, or update policies",
                    ));
                }
            }
            Kind::Service => {}
            Kind::System => self.validate_system()?,
        }

        if self.actions.len() > MAX_ACTIONS {
            return Err(Error::invalid(format!(
                "a workload declares at most {MAX_ACTIONS} actions"
            )));
        }

        for action in self.actions.values() {
            action.validate()?;
        }

        self.update.validate()?;
        self.validate_claims()?;
        if let Placement::Cluster(rules) = &self.placement {
            rules.validate()?;
            if rules.avoid.iter().any(|name| name.as_str() == self.name) {
                return Err(Error::invalid("a workload cannot avoid itself"));
            }
        }

        self.run_for_name(Name::create(self.name.clone())?)
            .validate()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Placement {
    #[default]
    Local,

    Cluster(Rules),
}

impl Placement {
    fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    // Also remove the volumes a stateful workload's replicas own, which
    // otherwise stay for a later deploy under the same name.
    #[serde(default, skip_serializing_if = "is_default")]
    pub volumes: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expectation>,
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

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum StateKind {
        Pending = "pending",
        Bound = "bound",
        Failed = "failed",
        Retiring = "retiring",
        Deleting = "deleting",
        Removed = "removed",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Pending => StateKind::Pending,
            Self::Bound { .. } => StateKind::Bound,
            Self::Failed { .. } => StateKind::Failed,
            Self::Retiring { .. } => StateKind::Retiring,
            Self::Deleting { .. } => StateKind::Deleting,
            Self::Removed => StateKind::Removed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RetirementPhase {
    Withdrawing,

    Draining { deadline: BootTime },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Workload {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default = "one")]
    pub generation: u64,

    #[serde(default = "one")]
    pub template_generation: u64,

    #[serde(default)]
    pub update: UpdateSettings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disruption: Option<Budget>,

    // One replica on each worker it covers, rather than a count.
    #[serde(default, skip_serializing_if = "is_default")]
    pub system: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobRunId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<schedule::State>,

    pub replicas: Vec<Replica>,

    pub desired_replicas: u16,

    pub id: WorkloadId,

    pub project: ProjectId,

    pub name: String,

    pub revision: RevisionId,

    pub state: Lifecycle,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_status: Option<UpdateStatus>,

    // The last revision an update finished with every replica on it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub healthy: Option<RevisionId>,

    // Whether removal also removes the volumes its replicas own.
    #[serde(default, skip_serializing_if = "is_default")]
    pub remove_volumes: bool,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(tag = "kind")]
    pub enum Lifecycle {
        Active = "active",
        Deleting = "deleting",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Replica {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Retirement>,

    #[serde(default = "one")]
    pub generation: u64,

    pub id: ReplicaId,

    pub ordinal: u16,

    // The worker a system workload's replica belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,

    pub run_request: RequestId,

    pub revision: RevisionId,

    pub state: State,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Blocked>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rollout: Option<Rollout>,
}

impl Replica {
    // Whether the replica runs the template generation or has a rollout to it.
    pub fn targets(&self, generation: u64) -> bool {
        self.generation == generation
            || self
                .rollout
                .as_ref()
                .is_some_and(|rollout| rollout.generation == generation)
    }

    pub fn retirement_launches(&self) -> Vec<(RequestId, RequestId, RequestId)> {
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
            (WORKLOAD_ENVIRONMENT.to_owned(), self.name.clone()),
            (
                REPLICA_ENVIRONMENT.to_owned(),
                format!("{}-{}", self.name, replica.ordinal),
            ),
            (
                REPLICA_ORDINAL_ENVIRONMENT.to_owned(),
                replica.ordinal.to_string(),
            ),
        ])
    }

    pub fn managed_publications(&self) -> bool {
        self.job.is_none()
    }

    pub fn job_replica(&self) -> Option<&Replica> {
        (self.job.is_some() && self.replicas.len() == 1).then(|| &self.replicas[0])
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Revision {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    pub id: RevisionId,

    pub workload: WorkloadId,

    pub spec: Template,

    pub mounts: Vec<VolumeMount>,
}

pub const MAX_OWNED_REPLICAS: usize = 128;

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result};

    use super::*;

    #[test]
    fn test_system_workloads_need_cluster_placement_and_no_count() -> Result {
        let system = |extra: serde_json::Value| -> Result<Spec> {
            let mut value = serde_json::json!({
                "name": "agent", "kind": "system", "image": "python", "egress": "none",
                "placement": {"mode": "cluster", "labels": {"zone": "a"}},
                "update": {"max_parallel": 2},
                "actions": {"flush": {"argv": ["/bin/flush"]}},
            });
            if let (Some(value), Some(extra)) = (value.as_object_mut(), extra.as_object()) {
                value.extend(extra.clone());
            }
            Ok(serde_json::from_value(value)?)
        };
        let spec = system(serde_json::json!({}))?;
        spec.validate()?;
        let update = spec.template.effective_update();
        assert_eq!(update.strategy, UpdateStrategy::StopBeforeStart);
        assert_eq!(update.max_parallel, 2);

        for refused in [
            serde_json::json!({"placement": {"mode": "local"}}),
            serde_json::json!({"replicas": 2}),
            serde_json::json!({"placement": {"mode": "cluster", "max_per_worker": 1}}),
            serde_json::json!({"http": {}}),
            serde_json::json!({"actions": {"flush": {"argv": []}}}),
        ] {
            assert_eq!(
                system(refused.clone())?
                    .validate()
                    .map_err(|error| error.category()),
                Err(Category::InvalidInput),
                "{refused}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_workloads_accept_local_autoscaling_and_cluster_jobs() -> Result {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"workers", "kind":"service", "image":"python", "egress":"none",
            "readiness":{"kind":"file", "path":"/tmp/ready"},
            "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}
        }))?;
        spec.validate()?;
        let mut job: Spec = serde_json::from_value(serde_json::json!({
            "name":"batch", "kind":"job", "image":"python", "egress":"none", "replicas":1
        }))?;
        job.template.placement = Placement::Cluster(Rules::default());
        job.validate()?;
        Ok(())
    }

    #[test]
    fn test_declarations_need_an_image_and_reject_unknown_fields() -> Result {
        let mut value = serde_json::json!(
            {"name":"job","kind":"job","egress":"none","replicas":1,"image":"cached"}
        );
        let spec: Spec = serde_json::from_value(value.clone())?;
        assert!(spec.validate().is_ok());
        assert_eq!(
            serde_json::from_value::<Spec>(serde_json::to_value(&spec)?)?,
            spec
        );
        value["typo"] = serde_json::json!(true);
        assert!(serde_json::from_value::<Spec>(value).is_err());
        let missing = serde_json::json!({"name":"job","kind":"job"});
        assert!(serde_json::from_value::<Spec>(missing).is_err());
        Ok(())
    }

    #[test]
    fn test_http_zero_policy_requires_local_http_publications_and_valid_limits() -> Result {
        let value = serde_json::json!({"name":"api","kind":"service","image":"fixture","replicas":0,
            "http":{},"published_ports":["8080:80"],"egress":"none",
            "autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":1}}});
        let spec: Spec = serde_json::from_value(value.clone())?;
        spec.validate()?;
        assert!(
            spec.template.effective_update().drain_timeout_ms
                >= Http::default().response_timeout_ms + Http::default().upstream_timeout_ms
        );
        assert!(Http::default().memory_mib() > 0);
        for patch in [
            serde_json::json!({"replicas":3}),
            serde_json::json!({"http":null}),
            serde_json::json!({"published_ports":[]}),
            serde_json::json!({"published_ports":["0.0.0.0:8080:80"]}),
            serde_json::json!({"placement":{"mode":"cluster","labels":{}}}),
            serde_json::json!({"http":{"max_waiting":0}}),
            serde_json::json!({"http":{"body_bytes":4096,"buffer_bytes":2048}}),
            serde_json::json!({"autoscale":{"min_replicas":0,"source":{"kind":"http","concurrency_per_replica":0}}}),
        ] {
            let mut invalid = value.clone();
            for (key, replacement) in patch.as_object().ok_or("invalid patch")? {
                invalid[key] = replacement.clone();
            }
            let invalid: Spec = serde_json::from_value(invalid)?;
            assert!(invalid.validate().is_err(), "accepted {patch}");
        }
        Ok(())
    }

    #[test]
    fn test_queue_zero_is_opt_in_and_connection_policies_keep_a_positive_minimum() -> Result {
        assert_eq!(autoscale::Policy::default().min_replicas, 1);
        let value = serde_json::json!({
            "name":"workers", "kind":"service", "image":"prepared", "replicas":0, "egress":"none",
            "autoscale":{"min_replicas":0,"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
        });
        let mut spec: Spec = serde_json::from_value(value)?;
        spec.validate()?;
        let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
        policy.max_replicas = 0;
        assert!(spec.validate().is_err());
        let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
        policy.max_replicas = 2;
        policy.source = autoscale::Source::default();
        spec.template.launch.published_ports = vec!["8080:80".parse()?];
        assert!(spec.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_policy_rejects_invalid_bounds_timing_and_unsupported_services() -> Result {
        let spec: Spec = serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","published_ports":["8080:80"],"autoscale":{}}),
        )?;
        spec.validate()?;
        for patch in [
            serde_json::json!({"min_replicas":0}),
            serde_json::json!({"min_replicas":3}),
            serde_json::json!({"max_replicas":17}),
            serde_json::json!({"source":{"kind":"connections","lower_connections":8,"upper_connections":8}}),
            serde_json::json!({"scale_up_window_ms":0}),
            serde_json::json!({"cooldown_ms":86_400_001}),
            serde_json::json!({"scale_down_window_ms":5_000}),
        ] {
            let policy: autoscale::Policy = serde_json::from_value(patch.clone())?;
            let error = spec
                .template
                .validate_autoscale(&policy)
                .err()
                .ok_or("accepted invalid policy")?;
            assert_eq!(error.category(), Category::InvalidInput, "{patch}");
        }
        let mut job = spec.clone();
        job.template.kind = Kind::Job;
        assert!(job.validate().is_err());
        let mut cluster = spec.clone();
        cluster.template.placement = Placement::Cluster(Rules::default());
        assert!(cluster.validate().is_err());
        let mut unpublished = spec;
        unpublished.template.launch.published_ports.clear();
        assert!(unpublished.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_queue_policy_validates_capacity_deadlines_and_unpublished_workers() -> Result {
        let mut value = serde_json::json!({"name":"workers","kind":"service","image":"fixture","egress":"none","autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":5000,"idle_timeout_ms":10000}}});
        let spec: Spec = serde_json::from_value(value.clone())?;
        spec.validate()?;
        for (field, invalid) in [
            ("capacity_per_replica", 0),
            ("capacity_per_replica", 1_000_001),
            ("report_ttl_ms", 0),
            ("report_ttl_ms", 86_400_001),
            ("idle_timeout_ms", 0),
            ("idle_timeout_ms", 86_400_001),
        ] {
            let mut invalid_value = value.clone();
            invalid_value["autoscale"]["source"][field] = invalid.into();
            let invalid_spec: Spec = serde_json::from_value(invalid_value)?;
            assert!(
                invalid_spec.validate().is_err(),
                "accepted {field}={invalid}"
            );
        }
        value["autoscale"]["upper_connections"] = 5.into();
        assert!(serde_json::from_value::<Spec>(value).is_err());
        Ok(())
    }

    #[test]
    fn test_volume_claims_make_a_service_stateful_and_updated_one_at_a_time() -> Result {
        let value = serde_json::json!({"name":"db","kind":"service","image":"postgres",
            "egress":"none","replicas":3,"volumes":{"data":{"size_mib":64,"path":"/data"}}});
        let spec: Spec = serde_json::from_value(value.clone())?;
        spec.validate()?;
        assert!(spec.template.ordered());
        let update = spec.template.effective_update();
        assert_eq!(update.strategy, UpdateStrategy::StopBeforeStart);
        assert_eq!(update.max_parallel, 1);
        let claims = spec.template.claims(2)?;
        assert_eq!(claims[0].0.volume_name()?.as_str(), "db-data-2");

        let refused = |change: serde_json::Value| -> Result<bool> {
            let mut value = value.clone();
            for (key, field) in change.as_object().ok_or("expected an object")? {
                value[key] = field.clone();
            }
            Ok(serde_json::from_value::<Spec>(value)?.validate().is_err())
        };
        assert!(refused(serde_json::json!({"kind":"job"}))?);
        assert!(refused(serde_json::json!({"name":"a".repeat(60)}))?);
        assert!(refused(
            serde_json::json!({"volumes":{"data":{"size_mib":1,"path":"/data"}}})
        )?);
        assert!(refused(serde_json::json!({"volumes":{
            "data":{"size_mib":64,"path":"/data"},"logs":{"size_mib":64,"path":"/data"}}}))?);
        assert!(refused(
            serde_json::json!({"autoscale":{"source":{"kind":"queue",
            "capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}})
        )?);
        assert!(!refused(serde_json::json!({"ordering":"parallel"}))?);
        assert!(refused(
            serde_json::json!({"ordering":"parallel","volumes":{}})
        )?);
        Ok(())
    }
}
