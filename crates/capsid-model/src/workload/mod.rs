mod action;
mod disruption;
mod inspection;
mod plan;
mod rollout;

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{is_default, named_enum, one, range};
use capsid_protocol::lifecycle::Command;
use serde::{Deserialize, Serialize};

pub use self::{
    action::{ActionRequest, ActionStarted, ActionStatusQuery},
    disruption::{
        Allowance, BUDGET_REASON, Budget, Disruption, HANDOVER_REASON, Handover, HandoverStage,
        StopReason,
    },
    inspection::{
        Acquisition, AcquisitionState, AcquisitionStateKind, Inspection, ReplicaInspection,
        RevisionInspection,
    },
    plan::{Action, Change, DeployPlan, Expectation, PlanRequest, PlannedReplica, changed_paths},
    rollout::{
        Migration, PromoteRequest, Revert, RollbackRequest, Rollout, Selection, TrafficRequest,
        UpdatePhase, UpdateSettings, UpdateState, UpdateStatus, UpdateStrategy,
    },
};
use crate::{
    CheckpointId, InstanceId, JobRunId, Launch, Name, NodeId, ProjectId, ReplicaId, RequestId,
    RevisionId, RunSpec, Runtime, Validate, VolumeMount, WorkloadId, WorkspaceMount,
    access::Principal,
    autoscale,
    error::{Error, Result},
    failure::Retirement,
    job::{Settings, schedule},
    ledger,
    placement::Blocked,
    publication::Tcp,
    script::HostSettings,
    standby::Standby,
    time::UnixMillis,
    volume::{Claim, Owner},
};

const MAX_ACTIONS: usize = 16;

pub const MAX_WORKLOADS: u64 = 4096;

pub const MAX_REPLICAS: u16 = 256;

// Live and retiring replicas together, so that an update can replace them all.
pub const MAX_OWNED_REPLICAS: usize = 2 * MAX_REPLICAS as usize;

// The workers one system workload covers.
pub const MAX_SYSTEM_REPLICAS: u16 = MAX_REPLICAS;

const MAX_CLAIMS: usize = 4;

// The variables each replica's environment names it with.
pub const WORKLOAD_ENVIRONMENT: &str = "CAPSID_WORKLOAD";

pub const REPLICA_ENVIRONMENT: &str = "CAPSID_REPLICA";

pub const REPLICA_ORDINAL_ENVIRONMENT: &str = "CAPSID_REPLICA_ORDINAL";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DesiredSelection {
    pub revision: RevisionId,

    pub replicas: u16,

    pub generation: u64,

    pub template_generation: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ScaleRequest {
    pub request_id: RequestId,

    pub replicas: u16,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "WorkloadKind"))]
    pub enum Kind {
        Service = "service",
        Job = "job",
        // One replica on every worker its placement rules cover.
        System = "system",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Spec {
    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<autoscale::Policy>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub disruption: Disruption,

    #[serde(default = "one::<u16>")]
    pub replicas: u16,

    #[serde(flatten)]
    pub template: Template,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum FailoverPolicy {
        #[default]
        Retain = "retain",
        ReplaceUnreachable = "replace_unreachable",
    }
}

// The flattened launch takes its own fields; what is left over is unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Template {
    pub name: Name,

    pub kind: Kind,

    #[serde(default, skip_serializing_if = "is_default")]
    pub tcp: Tcp,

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
    pub actions: BTreeMap<Name, Command>,

    // A checkpoint, by name or ID, that new replicas start from: each
    // stateless one, and a stateful one whose claims have no volumes yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<String>,

    // How long the one replica of a service stays idle before it sleeps.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sleep_after_ms: Option<u64>,

    // `none` unless set, which leaves it to `[dev]` in a `capsid.toml`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby: Option<Standby>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub standby_every_ms: Option<u64>,

    #[serde(flatten)]
    pub launch: Launch,
}

named_enum! {
    // How the replicas of a stateful workload start and stop. Ordered starts
    // ordinal N once N - 1 is ready, and stops and updates the highest first.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Ordering {
        #[default]
        Ordered = "ordered",
        Parallel = "parallel",
    }
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        if self.failover == FailoverPolicy::ReplaceUnreachable
            && self.template.kind != Kind::Service
        {
            return Err(Error::invalid(
                "replace_unreachable failover requires a service",
            ));
        }

        if self.failover == FailoverPolicy::ReplaceUnreachable
            && self.template.standby() == Standby::Always
        {
            return Err(Error::invalid(
                "a service with standby = \"always\" resumes from its standby when its worker is unreachable; leave failover unset",
            ));
        }

        if self.failover == FailoverPolicy::ReplaceUnreachable
            && self.template.rebuilds()
            && self.template.launch.runtime != Runtime::Firecracker
        {
            return Err(Error::invalid(
                "replace_unreachable with rebuild = true needs runtime = \"firecracker\", which stops the old replica before another one starts",
            ));
        }

        if let Some(policy) = &self.autoscale {
            self.template.validate_autoscale(policy)?;
            if !(policy.min_replicas..=policy.max_replicas).contains(&self.replicas) {
                return Err(Error::invalid(
                    "initial replicas must lie within autoscale bounds",
                ));
            }
        }

        if self.disruption != Disruption::default() && self.template.kind == Kind::Job {
            return Err(Error::invalid("jobs take no [disruption]"));
        }

        self.disruption.validate()?;
        if self.template.kind == Kind::Job && self.replicas != 1 {
            return Err(Error::invalid("finite jobs require exactly one replica"));
        }

        if self.template.kind == Kind::System && (self.replicas != 1 || self.autoscale.is_some()) {
            return Err(Error::invalid(
                "a system workload runs one replica on each worker it covers; leave replicas and autoscale unset",
            ));
        }

        range::check("replicas", self.replicas, 0..=MAX_REPLICAS)?;

        if self.replicas > 1 && self.template.launch.has_exclusive_storage() {
            return Err(Error::invalid(
                "exclusive volumes and workspace writers permit at most one replica",
            ));
        }

        if self.replicas > 1 && self.template.sleeps() {
            return Err(Error::invalid(
                "sleep_after_ms, standby, and memory_reserve_mib require a service with one replica",
            ));
        }
        self.template.validate()
    }
}

impl Template {
    // Whether its replica may have to sleep.
    pub fn sleeps(&self) -> bool {
        self.sleep_after_ms.is_some()
            || self.standby() != Standby::None
            || self.launch.resources.memory_reserve_mib.is_some()
    }

    pub fn standby(&self) -> Standby {
        self.standby.unwrap_or_default()
    }

    pub fn validate_autoscale(&self, policy: &autoscale::Policy) -> Result<()> {
        policy.validate()?;
        if self.sleeps() {
            return Err(Error::invalid(
                "a service that sleeps, has a standby, or reserves less memory can't autoscale; min_replicas = 0 stops an idle service",
            ));
        }

        if matches!(policy.source, autoscale::Source::Http { .. })
            && self.launch.exposed_ports.is_empty()
        {
            return Err(Error::invalid(
                "autoscaling by HTTP requests counts those of routes, so the service needs exposed_ports",
            ));
        }

        if self.kind != Kind::Service {
            return Err(Error::invalid("only a service autoscales"));
        }

        if self.launch.has_exclusive_storage() || self.stateful() {
            return Err(Error::invalid(
                "a service with exclusive storage or volume claims can't autoscale",
            ));
        }

        let connects = !self.launch.published_ports.is_empty() || self.provides_privately();
        if matches!(policy.source, autoscale::Source::Connections { .. })
            && !connects
            && (policy.cpu_percent.is_none() || policy.min_replicas == 0)
        {
            return Err(Error::invalid(
                "without a published port or a private service, autoscaling requires cpu_percent and min_replicas >= 1",
            ));
        }
        Ok(())
    }

    // A stateful replica's new revision mounts the volumes its old one holds,
    // so it replaces one replica at a time and stops it first.
    pub fn effective_update(&self) -> UpdateSettings {
        let mut settings = self.update.clone();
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
        let rules = &self.launch.placement;
        if rules.node.is_some()
            || !rules.prefer.is_empty()
            || rules.spread.is_some()
            || rules.max_per_worker.is_some()
            || !rules.avoid.is_empty()
        {
            return Err(Error::invalid(
                "a system workload's placement takes labels and tolerate only",
            ));
        }

        if self.stateful()
            || !self.launch.published_ports.is_empty()
            || self.launch.has_exclusive_storage()
        {
            return Err(Error::invalid(
                "a system workload has no volumes, published ports, or exclusive storage",
            ));
        }
        Ok(())
    }

    pub fn provides_privately(&self) -> bool {
        self.launch
            .private_network
            .as_ref()
            .is_some_and(|attachment| !attachment.provide.is_empty())
    }

    pub fn stateful(&self) -> bool {
        !self.volumes.is_empty()
    }

    // Whether a replica can do without the volumes that it has, and start on
    // another worker with empty ones.
    pub fn rebuilds(&self) -> bool {
        self.stateful()
            && self.launch.mounts.is_empty()
            && self.volumes.values().all(|claim| claim.rebuild)
    }

    // Whether replicas start one after another and stop from the highest.
    pub fn ordered(&self) -> bool {
        self.stateful() && self.ordering == Ordering::Ordered
    }

    // The owners of the volumes a replica with `ordinal` mounts, with their
    // claims.
    pub fn claims(&self, ordinal: u16) -> Vec<(Owner, &Claim)> {
        self.volumes
            .iter()
            .map(|(claim, spec)| {
                let owner = Owner {
                    workload: self.name.clone(),
                    claim: claim.clone(),
                    ordinal,
                };
                (owner, spec)
            })
            .collect()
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
            return Err(Error::invalid(format!(
                "a stateful workload declares at most {MAX_CLAIMS} volume claims"
            )));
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
        for (owner, claim) in self.claims(MAX_REPLICAS - 1) {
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
            sleep_after_ms: self.sleep_after_ms,
            standby: self.standby(),
            standby_every_ms: self.standby_every_ms,
            ..RunSpec::new(name, self.launch.clone())
        }
    }
}

impl Validate for Template {
    fn validate(&self) -> Result<()> {
        let launch = &self.launch;
        self.tcp.validate()?;
        if self.tcp != Tcp::default() && launch.published_ports.is_empty() {
            return Err(Error::invalid("[tcp] requires published ports"));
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
        if self.seed.is_some() {
            if self.kind != Kind::Service {
                return Err(Error::invalid("only a service starts from a seed"));
            }

            if !launch.mounts.is_empty() {
                return Err(Error::invalid(
                    "a seeded workload's volumes come from its claims",
                ));
            }

            if self.volumes.values().any(|claim| claim.rebuild) {
                return Err(Error::invalid(
                    "a seed fills the volumes that rebuild = true wants empty",
                ));
            }
        }

        if self.sleeps() && self.kind != Kind::Service {
            return Err(Error::invalid(
                "only a service takes sleep_after_ms, standby, and memory_reserve_mib",
            ));
        }

        if self.kind != Kind::Service {
            ledger::Binding::check_outside_service(&launch.ledgers)?;
        }

        if launch.placement.avoid.contains(&self.name) {
            return Err(Error::invalid("a workload cannot avoid itself"));
        }

        self.run_for_name(self.name.clone()).validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    pub request_id: RequestId,

    // Also remove the volumes a stateful workload's replicas own, which
    // otherwise stay for a later deploy under the same name.
    #[serde(default, skip_serializing_if = "is_default")]
    pub volumes: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expect: Option<Expectation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "WorkloadState"))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetirementPhase {
    Withdrawing,

    Draining { deadline_at: UnixMillis },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Workload {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default = "one::<u64>")]
    pub generation: u64,

    #[serde(default = "one::<u64>")]
    pub template_generation: u64,

    #[serde(default)]
    pub update: UpdateSettings,

    #[serde(default, skip_serializing_if = "is_default")]
    pub disruption: Disruption,

    // One replica on each worker it covers, rather than a count.
    #[serde(default, skip_serializing_if = "is_default")]
    pub system: bool,

    // The leader runs it for the project's scripts, with these settings;
    // nobody else changes or removes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub script_host: Option<HostSettings>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobRunId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<schedule::State>,

    pub replicas: Vec<Replica>,

    pub desired_replicas: u16,

    pub id: WorkloadId,

    pub project: ProjectId,

    pub name: Name,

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

    // How many volumes each ordinal has had for a claim, so that the next one is
    // known to take their place.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub claimed: BTreeMap<Name, BTreeMap<u16, u32>>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[serde(tag = "kind")]
    pub enum Lifecycle {
        Active = "active",
        Deleting = "deleting",
        Removed = "removed",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Replica {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Retirement>,

    #[serde(default = "one::<u64>")]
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

// A launch of a replica that retires, with the requests that stop it and
// remove it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiringLaunch {
    pub run: RequestId,

    pub stop: RequestId,

    pub remove: RequestId,
}

impl Replica {
    // The rollout that still replaces the replica's instance.
    pub fn active_rollout(&self) -> Option<&Rollout> {
        self.rollout
            .as_ref()
            .filter(|rollout| !rollout.phase.terminal())
    }

    // Whether the replica runs the template generation or has a rollout to it.
    pub fn targets(&self, generation: u64) -> bool {
        self.generation == generation
            || self
                .rollout
                .as_ref()
                .is_some_and(|rollout| rollout.generation == generation)
    }

    pub fn retirement_launches(&self) -> Vec<RetiringLaunch> {
        let (State::Retiring { stop, remove, .. } | State::Deleting { stop, remove }) = self.state
        else {
            return Vec::new();
        };
        let mut launches = vec![RetiringLaunch {
            run: self.run_request,
            stop,
            remove,
        }];
        if let Some(rollout) = &self.rollout {
            for launch in [
                RetiringLaunch {
                    run: rollout.previous.run_request,
                    stop: rollout.stop,
                    remove: rollout.remove,
                },
                RetiringLaunch {
                    run: rollout.selection.run_request,
                    stop: rollout.cancel_stop,
                    remove: rollout.cancel_remove,
                },
            ] {
                if !launches.iter().any(|known| known.run == launch.run) {
                    launches.push(launch);
                }
            }
        }
        launches
    }
}

impl Workload {
    pub fn replica_environment(&self, replica: &Replica) -> BTreeMap<String, String> {
        BTreeMap::from([
            (WORKLOAD_ENVIRONMENT.to_owned(), self.name.to_string()),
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

    // The replica that a job runs in. Others are on workers that the job left,
    // and wait there to be removed.
    pub fn job_replica(&self) -> Option<&Replica> {
        self.job?;
        self.replicas
            .iter()
            .find(|replica| replica.failure.is_none())
    }
}

// no-slop-allow: require-deny-unknown-fields -- `#[serde(flatten)]` embeds it in a revision's inspection
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Revision {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub workspaces: Vec<WorkspaceMount>,

    pub id: RevisionId,

    pub workload: WorkloadId,

    pub spec: Template,

    pub mounts: Vec<VolumeMount>,

    // The checkpoint the template's seed named when it was deployed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<CheckpointId>,
}

#[cfg(test)]
mod tests;
