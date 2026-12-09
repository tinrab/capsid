pub mod queue;

use std::fmt;

use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

use crate::{
    ObserverId, ProcessIdentity, RequestId, Validate, WorkloadId,
    error::{Error, Result},
    publication::{PublicationTarget, SAMPLE_MAX_AGE_MS},
    time::UnixMillis,
    workload::MAX_REPLICAS,
};

pub(crate) fn replica_bounds() -> Error {
    Error::invalid(format!(
        "autoscale replica bounds require 0 <= min_replicas <= max_replicas and 1 <= max_replicas <= {MAX_REPLICAS}"
    ))
}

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

impl Validate for Policy {
    fn validate(&self) -> Result<()> {
        if self.max_replicas == 0 || self.min_replicas > self.max_replicas {
            return Err(replica_bounds());
        }

        self.source.validate()?;
        if self.min_replicas == 0 && matches!(self.source, Source::Connections { .. }) {
            return Err(Error::invalid(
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
            return Err(Error::invalid(
                "autoscale timings must be 1..86400000 milliseconds with a longer scale-down window",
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

impl Validate for Source {
    fn validate(&self) -> Result<()> {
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
            _ => Err(Error::invalid(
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

impl Mode {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active)
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Direction {
        Up = "up",
        Down = "down",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConnectionDemand {
    pub publisher: ProcessIdentity,

    pub route_generation: u64,

    pub collected_at: UnixMillis,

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

    pub collected_at: UnixMillis,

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
    pub fn collected_at(&self) -> UnixMillis {
        match self {
            Self::Connections(sample) => sample.collected_at,
            Self::Http(sample) => sample.collected_at,
            Self::Queue(sample) => sample.received_at,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Window {
    pub direction: Direction,

    pub since: UnixMillis,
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

impl fmt::Display for Progress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Paused => formatter.write_str("paused"),
            Self::Blocked { reason } => write!(formatter, "blocked: {reason}"),
            Self::Observing => formatter.write_str("observing"),
            Self::Cooldown => formatter.write_str("cooldown"),
            Self::Balanced => formatter.write_str("balanced"),
            Self::AtLimit { direction } => write!(formatter, "at limit ({direction})"),
            Self::Scaling => formatter.write_str("scaling"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub request_id: RequestId,

    pub accepted_at: UnixMillis,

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

    pub cooldown_until: Option<UnixMillis>,

    pub last_decision: Option<Decision>,

    pub progress: Progress,

    pub observer: Option<ObserverId>,

    pub observer_started: Option<UnixMillis>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ExecutionLifecycle {
    Paused,

    Removing,

    Removed,

    Quiescing,

    Cancelling,

    Retiring,

    Draining,

    Asleep,

    Waking { blocked: Option<String> },

    Running,
}

impl fmt::Display for ExecutionLifecycle {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Paused => formatter.write_str("paused"),
            Self::Removing => formatter.write_str("removing"),
            Self::Removed => formatter.write_str("removed"),
            Self::Quiescing => formatter.write_str("quiescing"),
            Self::Cancelling => formatter.write_str("cancelling"),
            Self::Retiring => formatter.write_str("retiring"),
            Self::Draining => formatter.write_str("draining"),
            Self::Asleep => formatter.write_str("asleep"),
            Self::Waking { blocked: None } => formatter.write_str("waking"),
            Self::Waking {
                blocked: Some(reason),
            } => write!(formatter, "waking: {reason}"),
            Self::Running => formatter.write_str("running"),
        }
    }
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
    pub fn new(
        control: Control,
        queue: Option<queue::State>,
        now: UnixMillis,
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
                    .map(|sample| sample.received_at)
            })
            .filter(|collected_at| collected_at.reached_by(now))
            .map(|collected_at| now.as_ms() - collected_at.as_ms());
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
