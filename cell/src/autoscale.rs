//! Controller-owned local service scaling from connections or application queue demand.

use std::io;

use serde::{Deserialize, Serialize};

use crate::{
    domain::{ProcessIdentity, RequestId, WorkloadId},
    restart::BootTime,
    workload::{Kind, MAX_REPLICAS, Placement, Template},
};

#[cfg(target_os = "linux")]
pub(crate) mod runtime;

mod inspection;
pub mod queue;
pub use inspection::ExecutionLifecycle;

/// Explicit policy and controller API capability.
pub const VERSION: u32 = 4;
/// Samples older than this cannot authorize a scaling decision.
pub const SAMPLE_MAX_AGE_MS: u64 = 5_000;

/// Opt-in demand policy for a local service.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    /// Smallest automatically selected count; queue and HTTP policies may select zero.
    pub min_replicas: u16,
    /// Largest automatically selected replica count.
    pub max_replicas: u16,
    /// Exactly one source of demand and its source-specific limits.
    pub source: Source,
    /// Sustained high-demand observation window.
    pub scale_up_window_ms: u64,
    /// Sustained low-demand window, longer than the scale-up window.
    pub scale_down_window_ms: u64,
    /// Minimum delay between accepted automatic decisions.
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
    /// Reject unsupported services and invalid bounds before accepting a declaration.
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

/// Demand units and source-specific safety limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    /// Active connections per ready serving replica.
    Connections {
        /// Strict upper threshold for scale-up.
        upper_connections: u32,
        /// Strict lower threshold for scale-down.
        lower_connections: u32,
    },
    /// Publisher-owned concurrent HTTP requests, including waiting clients.
    Http {
        /// Target simultaneous requests per ready replica.
        concurrency_per_replica: u32,
    },
    /// One application's authoritative queue, with cooperative idle retirement.
    Queue {
        /// Maximum simultaneous tasks each worker can execute.
        capacity_per_replica: u32,
        /// Maximum age of an accepted report in controller time.
        report_ttl_ms: u64,
        /// Maximum wait for an idle acknowledgement before cancellation.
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

/// Ownership of the desired replica count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mode {
    /// New observations may authorize count changes.
    Active,
    /// Only an explicit resume can return count ownership to the scaler.
    Paused {
        /// Operator action that paused this policy.
        reason: String,
    },
}

/// Direction of a sustained demand observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Direction {
    /// Add one replica.
    Up,
    /// Remove one replica through ordinary draining.
    Down,
}

/// Complete sample tied to the publisher and current acknowledged route.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionDemand {
    /// Exact process that observed every managed listener.
    pub publisher: ProcessIdentity,
    /// Acknowledged route generation.
    pub route_generation: u64,
    /// Boot-relative collection time, including an explicit fresh zero.
    pub collected_at: BootTime,
    /// Connections on eligible current serving attempts.
    pub serving_connections: u64,
    /// Connections on withdrawn attempts, excluded from scaling demand.
    pub draining_connections: u64,
    /// Number of eligible ready serving replicas.
    pub ready_replicas: u16,
    /// Exact serving instance and attempt identities included in this sample.
    pub targets: Vec<crate::workload::PublicationTarget>,
}

/// Complete HTTP observation fenced to the current publisher and policy.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpDemand {
    /// Exact observing publisher process.
    pub publisher: ProcessIdentity,
    /// Route whose membership the publisher acknowledged.
    pub route_generation: u64,
    /// Policy generation acknowledged by this publisher.
    pub policy_generation: u64,
    /// Fresh sample time on the current host boot.
    pub collected_at: BootTime,
    /// Admitted requests not dispatched yet.
    pub waiting: u32,
    /// Requests dispatched on serving or draining attempts.
    pub active: u32,
}

/// A complete observation in the units of the selected demand source.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Demand {
    /// Publisher-owned connection sample.
    Connections(ConnectionDemand),
    /// Publisher-owned request observation, including zero-worker demand.
    Http(HttpDemand),
    /// Application-owned queue report accepted by the controller.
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

/// Consecutive samples supporting one direction. Daemon restart resets this window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    /// Proposed scaling direction.
    pub direction: Direction,
    /// First supporting sample from this publisher route.
    pub since: BootTime,
}

/// Last useful explanation, independent of the replica reconciliation lifecycle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Progress {
    /// An operator owns the count until explicit resume.
    Paused,
    /// A prerequisite currently prevents a decision.
    Blocked {
        /// Bounded explanation of missing metrics or replica progress.
        reason: String,
    },
    /// High or low demand has not yet satisfied its observation window.
    Observing,
    /// A previous decision's minimum delay has not passed.
    Cooldown,
    /// Demand lies between the configured thresholds.
    Balanced,
    /// The policy's configured bound prevents another step.
    AtLimit {
        /// Direction that reached its bound.
        direction: Direction,
    },
    /// An accepted decision is being reconciled through ordinary scaling.
    Scaling,
}

/// One accepted automatic count change and its original authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    /// Durable idempotency identity, shared with its scaling receipt.
    pub request_id: RequestId,
    /// Time the controller accepted this decision.
    pub accepted_at: BootTime,
    /// Policy generation that authorized the change.
    pub policy_generation: u64,
    /// Workload generation before the change.
    pub workload_generation: u64,
    /// Previous desired replica count.
    pub previous_replicas: u16,
    /// Accepted desired replica count.
    pub desired_replicas: u16,
    /// Complete demand used to select the count.
    pub demand: Demand,
    /// Human-readable explanation in the demand source's units.
    pub reason: String,
}

/// Durable policy ownership and bounded observation state, separate from template revisions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Control {
    /// Immutable declaration identity, never resolved again by a reused name.
    pub workload: WorkloadId,
    /// Generation changed by operator ownership and configuration mutations.
    pub generation: u64,
    /// Current configured demand policy.
    pub policy: Policy,
    /// Owner of automatic count decisions.
    pub mode: Mode,
    /// Last evaluated demand, absent when unavailable.
    pub demand: Option<Demand>,
    /// Current consecutive observation window.
    pub window: Option<Window>,
    /// Minimum delay after the last automatic count change.
    pub cooldown_until: Option<BootTime>,
    /// Last accepted automatic decision.
    pub last_decision: Option<Decision>,
    /// Current explanation for the operator.
    pub progress: Progress,
    /// Daemon observation identity; a new daemon must gather a new window.
    pub(crate) observer: Option<uuid::Uuid>,
    /// Earliest sample permitted for the current daemon and ownership generation.
    pub observer_started: Option<BootTime>,
}

/// Policy state with sample freshness evaluated at the time of inspection.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Inspection {
    /// Durable policy and latest observation, retaining their ordinary field names.
    #[serde(flatten)]
    pub control: Control,
    /// Age of a sample from this host boot, absent when unavailable or incomparable.
    pub sample_age_ms: Option<u64>,
    /// Largest age permitted to authorize a scaling decision.
    pub sample_max_age_ms: u64,
    /// Reporter ownership and the current cooperative retirement operation.
    pub queue: Option<queue::State>,
    /// Queue service execution and cleanup, independent of desired count alone.
    pub queue_lifecycle: Option<ExecutionLifecycle>,
    /// HTTP execution and cleanup lifecycle, independent of desired count.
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

/// Explicit ownership mutation. Declaration changes configure or remove the policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Preserve configuration while giving the operator count ownership.
    Pause,
    /// Resume decisions under the current validated policy.
    Resume,
}

/// Idempotent operator mutation of one retained policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    /// Stable identity across disconnects and subsequent name reuse.
    pub request_id: RequestId,
    /// Requested count owner.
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
