use std::io;

use serde::{Deserialize, Serialize};

use crate::{
    domain::{ProcessIdentity, RequestId, WorkloadId},
    restart::BootTime,
    workload::{Kind, MAX_REPLICAS, Placement, PublicationTarget, Template},
};

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

mod inspection;
pub mod queue;

pub use inspection::ExecutionLifecycle;

pub const SAMPLE_MAX_AGE_MS: u64 = 5_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub min_replicas: u16,

    pub max_replicas: u16,

    pub source: Source,

    pub scale_up_window_ms: u64,

    pub scale_down_window_ms: u64,

    pub cooldown_ms: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            min_replicas: 1,
            max_replicas: 2,
            source: Source::default(),
            scale_up_window_ms: 5_000,
            scale_down_window_ms: 60_000,
            cooldown_ms: 15_000,
        }
    }
}

impl Policy {
    pub fn validate(&self, template: &Template) -> io::Result<()> {
        if self.max_replicas == 0
            || self.min_replicas > self.max_replicas
            || self.max_replicas > MAX_REPLICAS
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "autoscale replica bounds require 0 <= min_replicas <= max_replicas and 1 <= max_replicas <= 16",
            ));
        }

        self.source.validate()?;
        if matches!(self.source, Source::Http { .. }) != template.http.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "HTTP autoscaling requires HTTP publications; HTTP publications cannot use TCP or application queue demand",
            ));
        }

        if self.min_replicas == 0 && matches!(self.source, Source::Connections { .. }) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connection policies require min_replicas >= 1; scale-to-zero requires an independent queue reporter or HTTP publications",
            ));
        }

        if [
            self.scale_up_window_ms,
            self.scale_down_window_ms,
            self.cooldown_ms,
        ]
        .iter()
        .any(|value| *value == 0 || *value > 86_400_000)
            || self.scale_down_window_ms <= self.scale_up_window_ms
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "autoscale timings must be 1..86400000 milliseconds with a longer scale-down window",
            ));
        }

        if template.kind != Kind::Service
            || !matches!(template.placement, Placement::Local)
            || matches!(self.source, Source::Connections { .. }) && template.publish.is_empty()
            || template.has_exclusive_storage()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "autoscaling requires a local service without exclusive storage; connection policies also require managed TCP publications",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    Connections {
        upper_connections: u32,

        lower_connections: u32,
    },

    Http {
        concurrency_per_replica: u32,
    },

    Queue {
        capacity_per_replica: u32,

        report_ttl_ms: u64,

        idle_timeout_ms: u64,
    },
}

impl Default for Source {
    fn default() -> Self {
        Self::Connections {
            upper_connections: 8,
            lower_connections: 2,
        }
    }
}

impl Source {
    fn validate(&self) -> io::Result<()> {
        match self {
            Self::Http {
                concurrency_per_replica,
            } if (1..=1024).contains(concurrency_per_replica) => Ok(()),
            Self::Connections {
                upper_connections,
                lower_connections,
            } if lower_connections < upper_connections => Ok(()),
            Self::Queue {
                capacity_per_replica,
                report_ttl_ms,
                idle_timeout_ms,
            } if (1..=1_000_000).contains(capacity_per_replica)
                && (1..=86_400_000).contains(report_ttl_ms)
                && (1..=86_400_000).contains(idle_timeout_ms) =>
            {
                Ok(())
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid autoscale demand thresholds, capacity, or deadlines",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mode {
    Active,

    Paused { reason: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    Up,

    Down,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionDemand {
    pub publisher: ProcessIdentity,

    pub route_generation: u64,

    pub collected_at: BootTime,

    pub serving_connections: u64,

    pub draining_connections: u64,

    pub ready_replicas: u16,

    pub targets: Vec<PublicationTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpDemand {
    pub publisher: ProcessIdentity,

    pub route_generation: u64,

    pub policy_generation: u64,

    pub collected_at: BootTime,

    pub waiting: u32,

    pub active: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Demand {
    Connections(ConnectionDemand),

    Http(HttpDemand),

    Queue(queue::Observation),
}

impl Demand {
    pub(crate) fn collected_at(&self) -> &BootTime {
        match self {
            Self::Connections(sample) => &sample.collected_at,
            Self::Http(sample) => &sample.collected_at,
            Self::Queue(sample) => &sample.received_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub direction: Direction,

    pub since: BootTime,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Progress {
    Paused,

    Blocked { reason: String },

    Observing,

    Cooldown,

    Balanced,

    AtLimit { direction: Direction },

    Scaling,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub request_id: RequestId,

    pub accepted_at: BootTime,

    pub policy_generation: u64,

    pub workload_generation: u64,

    pub previous_replicas: u16,

    pub desired_replicas: u16,

    pub demand: Demand,

    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub workload: WorkloadId,

    pub generation: u64,

    pub policy: Policy,

    pub mode: Mode,

    pub demand: Option<Demand>,

    pub window: Option<Window>,

    pub cooldown_until: Option<BootTime>,

    pub last_decision: Option<Decision>,

    pub progress: Progress,

    pub(crate) observer: Option<uuid::Uuid>,

    pub observer_started: Option<BootTime>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    #[serde(flatten)]
    pub control: Control,

    pub sample_age_ms: Option<u64>,

    pub sample_max_age_ms: u64,

    pub queue: Option<queue::State>,

    pub queue_lifecycle: Option<ExecutionLifecycle>,

    pub http_lifecycle: Option<ExecutionLifecycle>,
}

impl Inspection {
    pub(crate) fn new(
        control: Control,
        queue: Option<queue::State>,
        now: &BootTime,
        queue_lifecycle: Option<ExecutionLifecycle>,
    ) -> Self {
        let sample_age_ms = control
            .demand
            .as_ref()
            .map(Demand::collected_at)
            .or_else(|| {
                queue
                    .as_ref()
                    .and_then(|state| state.observation.as_ref())
                    .map(|sample| &sample.received_at)
            })
            .filter(|collected_at| collected_at.reached_by(now))
            .map(|collected_at| now.millis - collected_at.millis);
        let sample_max_age_ms = match control.policy.source {
            Source::Queue { report_ttl_ms, .. } => report_ttl_ms,
            Source::Connections { .. } | Source::Http { .. } => SAMPLE_MAX_AGE_MS,
        };
        Self {
            control,
            sample_age_ms,
            sample_max_age_ms,
            queue,
            queue_lifecycle,
            http_lifecycle: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    Pause,

    Resume,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    pub request_id: RequestId,

    pub action: Action,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_queue_zero_is_opt_in_and_connection_policies_keep_a_positive_minimum()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(Policy::default().min_replicas, 1);
        for source in ["image", "template"] {
            let mut value = serde_json::json!({
                "name":"workers", "kind":"service", "replicas":0, "egress":"none",
                "autoscale":{"min_replicas":0,"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":2000,"idle_timeout_ms":10000}}
            });
            value[source] = "prepared".into();
            let mut spec: crate::workload::Spec = serde_json::from_value(value)?;
            spec.validate()?;
            let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
            policy.max_replicas = 0;
            assert!(spec.validate().is_err());
            let policy = spec.autoscale.as_mut().ok_or("missing policy")?;
            policy.max_replicas = 2;
            policy.source = Source::default();
            spec.template.publish = vec!["8080:80".parse()?];
            assert!(spec.validate().is_err());
        }
        Ok(())
    }

    #[test]
    fn test_policy_rejects_invalid_bounds_timing_and_unsupported_services()
    -> Result<(), Box<dyn std::error::Error>> {
        let spec: crate::workload::Spec = serde_json::from_value(
            serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","publish":["8080:80"],"autoscale":{}}),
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
            let policy: Policy = serde_json::from_value(patch.clone())?;
            let error = policy
                .validate(&spec.template)
                .err()
                .ok_or("accepted invalid policy")?;
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{patch}");
        }
        let mut job = spec.clone();
        job.kind = Kind::Job;
        assert!(job.validate().is_err());
        let mut cluster = spec.clone();
        cluster.placement = Placement::Cluster {
            labels: Default::default(),
        };
        assert!(cluster.validate().is_err());
        let mut unpublished = spec;
        unpublished.publish.clear();
        assert!(unpublished.validate().is_err());
        Ok(())
    }

    #[test]
    fn test_queue_policy_validates_capacity_deadlines_and_unpublished_workers()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut value = serde_json::json!({"name":"workers","kind":"service","image":"fixture","egress":"none","autoscale":{"source":{"kind":"queue","capacity_per_replica":1,"report_ttl_ms":5000,"idle_timeout_ms":10000}}});
        let spec: crate::workload::Spec = serde_json::from_value(value.clone())?;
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
            let invalid_spec: crate::workload::Spec = serde_json::from_value(invalid_value)?;
            assert!(
                invalid_spec.validate().is_err(),
                "accepted {field}={invalid}"
            );
        }
        value["autoscale"]["upper_connections"] = 5.into();
        assert!(serde_json::from_value::<crate::workload::Spec>(value).is_err());
        Ok(())
    }
}
