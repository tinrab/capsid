use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::{
    Instance, InstanceId, InstanceSpec, JobRunId, Launch, Name, NodeId, ReplicaId, RequestId,
    RevisionId, RunSpec, TemplateId, Validate, VolumeMount, WorkloadId, WorkspaceMount, autoscale,
    cluster::Labels,
    error::{Error, Result},
    failure::Retirement,
    is_default,
    job::{Run, Settings},
    one,
    publication::{Http, Publication},
    run::{RunSource, RunStage},
    time::BootTime,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migration {
    pub node: NodeId,

    pub request_id: RequestId,
}

pub const MAX_WORKLOADS: usize = 128;

pub const MAX_REPLICAS: u16 = 16;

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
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

    #[serde(default = "one")]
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
pub struct Spec {
    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<autoscale::Policy>,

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Template {
    pub name: String,

    pub kind: Kind,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<Http>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub events: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub placement: Placement,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<Settings>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub update: UpdateSettings,

    #[serde(flatten)]
    pub launch: Launch,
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

        if self.template.kind == Kind::Job && self.replicas != 1 {
            return Err(Error::invalid("finite jobs require exactly one replica"));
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
        {
            return Err(Error::invalid(
                "autoscaling requires a local service without exclusive storage; connection policies also require managed TCP publications",
            ));
        }
        Ok(())
    }

    pub fn effective_update(&self) -> UpdateSettings {
        let mut settings = self.update.clone();
        if let Some(http) = &self.http {
            settings.drain_timeout_ms = settings
                .drain_timeout_ms
                .max(http.upstream_timeout_ms + http.response_timeout_ms + 1000);
        }
        settings
    }

    pub fn validate(&self) -> Result<()> {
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
            Kind::Service if self.job.is_some() => {
                return Err(Error::invalid("job settings require kind = 'job'"));
            }
            Kind::Job => {
                self.job.clone().unwrap_or_default().validate()?;
                if !launch.restart.is_never()
                    || !launch.published_ports.is_empty()
                    || launch.readiness.is_some()
                    || self.update != UpdateSettings::default()
                {
                    return Err(Error::invalid(
                        "jobs use [job] retry settings and cannot declare service restart, publication, readiness, or update policies",
                    ));
                }
            }
            Kind::Service => {}
        }

        if !(100..=600_000).contains(&self.update.ready_timeout_ms)
            || self.update.drain_timeout_ms > 300_000
        {
            return Err(Error::invalid(
                "update readiness deadline must be 100..600000 ms and drain deadline 0..300000 ms",
            ));
        }

        self.run_for_name(Name::create(self.name.clone())?)
            .validate()
    }

    pub fn run(&self, revision: RevisionId) -> RunSpec {
        self.run_for_name(Name::workload_run(revision.as_uuid()))
    }

    fn run_for_name(&self, name: Name) -> RunSpec {
        RunSpec {
            name,
            auto_remove: false,
            launch: self.launch.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case", deny_unknown_fields)]
pub enum Placement {
    #[default]
    Local,

    Cluster {
        #[serde(default)]
        labels: Labels,
    },
}

impl Placement {
    pub fn is_local(&self) -> bool {
        matches!(self, Self::Local)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeployRequest {
    pub request_id: RequestId,

    pub spec: Spec,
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
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<crate::access::Principal>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub failover: FailoverPolicy,

    #[serde(default = "one")]
    pub generation: u64,

    #[serde(default = "one")]
    pub template_generation: u64,

    #[serde(default)]
    pub update: UpdateSettings,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<JobRunId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<crate::job::schedule::State>,

    pub replicas: Vec<Replica>,

    pub desired_replicas: u16,

    pub id: WorkloadId,

    pub project: crate::ProjectId,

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

    #[serde(default = "one")]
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

pub const MAX_OWNED_REPLICAS: usize = 64;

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
        template: Option<TemplateId>,

        manifest: capsid_protocol::ContentDigest,

        resolved: Box<InstanceSpec>,
    },

    Failed {
        reason: String,
    },
}

#[derive(Serialize, Deserialize)]
pub struct Inspection {
    #[serde(default)]
    pub autoscale: Option<autoscale::Inspection>,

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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Category, testing::Result};

    #[test]
    fn test_template_workloads_accept_local_autoscaling_and_cluster_jobs() -> Result {
        let spec: Spec = serde_json::from_value(serde_json::json!({
            "name":"workers", "kind":"service", "template":"python", "egress":"none",
            "readiness":{"kind":"file", "path":"/tmp/ready"},
            "autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":3000,"idle_timeout_ms":10000}}
        }))?;
        spec.validate()?;
        let mut job: Spec = serde_json::from_value(serde_json::json!({
            "name":"batch", "kind":"job", "template":"python", "egress":"none", "replicas":1
        }))?;
        job.template.placement = Placement::Cluster {
            labels: Labels::default(),
        };
        job.validate()?;
        Ok(())
    }

    #[test]
    fn test_declarations_accept_one_source_and_reject_unknown_or_conflicting_fields() -> Result {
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
        for source in ["image", "template"] {
            let mut value = serde_json::json!({
                "name":"workers", "kind":"service", "replicas":0, "egress":"none",
                "autoscale":{"min_replicas":0,"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
            });
            value[source] = "prepared".into();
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
        }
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
        cluster.template.placement = Placement::Cluster {
            labels: Default::default(),
        };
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
}
