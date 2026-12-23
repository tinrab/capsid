pub mod queue;

use std::fmt;

use capsid_core::{
    named_enum, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    RequestId, Validate, WorkloadId,
    error::{Error, Result},
    load::Reporter,
    time::UnixMillis,
    workload::MAX_REPLICAS,
};

const MAX_WINDOW_MS: u64 = DAY_MS;

const MAX_DEMAND_PER_REPLICA: u32 = 1024;

const MAX_QUEUE_CAPACITY: u32 = 1_000_000;

const MAX_REPORT_TTL_MS: u64 = DAY_MS;

const MAX_IDLE_TIMEOUT_MS: u64 = DAY_MS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AutoscalePolicy"))]
#[serde(default, deny_unknown_fields)]
pub struct Policy {
    pub min_replicas: u16,

    pub max_replicas: u16,

    pub source: Source,

    // How busy the CPUs of a replica should be. It can only add replicas to
    // those that the source calls for.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<u8>,

    pub scale_up_window_ms: u64,

    pub scale_down_window_ms: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            min_replicas: 1,
            max_replicas: 2,
            source: Source::default(),
            cpu_percent: None,
            scale_up_window_ms: 5 * SECOND_MS,
            scale_down_window_ms: MINUTE_MS,
        }
    }
}

impl Validate for Policy {
    fn validate(&self) -> Result<()> {
        range::check("max_replicas", self.max_replicas, 1..=MAX_REPLICAS)?;
        range::check("min_replicas", self.min_replicas, 0..=self.max_replicas)?;
        self.source.validate()?;
        if let Some(percent) = self.cpu_percent {
            range::check("cpu_percent", percent, 1..=100)?;
            if matches!(self.source, Source::Queue { .. }) {
                return Err(Error::invalid(
                    "cpu_percent does not go with a queue, whose workers stop only when they say that they are idle",
                ));
            }
        }

        range::check(
            "scale_up_window_ms",
            self.scale_up_window_ms,
            0..=MAX_WINDOW_MS,
        )?;
        range::check(
            "scale_down_window_ms",
            self.scale_down_window_ms,
            1..=MAX_WINDOW_MS,
        )?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    Connections {
        connections_per_replica: u32,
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
            connections_per_replica: 8,
        }
    }
}

impl Source {
    // How much one replica takes, of whatever the source counts.
    pub fn per_replica(&self) -> u32 {
        match self {
            Self::Connections {
                connections_per_replica: capacity,
            }
            | Self::Http {
                concurrency_per_replica: capacity,
            }
            | Self::Queue {
                capacity_per_replica: capacity,
                ..
            } => *capacity,
        }
    }
}

impl Validate for Source {
    fn validate(&self) -> Result<()> {
        match *self {
            Self::Connections {
                connections_per_replica,
            } => range::check(
                "connections_per_replica",
                connections_per_replica,
                1..=MAX_DEMAND_PER_REPLICA,
            )?,
            Self::Http {
                concurrency_per_replica,
            } => range::check(
                "concurrency_per_replica",
                concurrency_per_replica,
                1..=MAX_DEMAND_PER_REPLICA,
            )?,
            Self::Queue {
                capacity_per_replica,
                report_ttl_ms,
                idle_timeout_ms,
            } => {
                range::check(
                    "capacity_per_replica",
                    capacity_per_replica,
                    1..=MAX_QUEUE_CAPACITY,
                )?;
                range::check("report_ttl_ms", report_ttl_ms, 1..=MAX_REPORT_TTL_MS)?;
                range::check("idle_timeout_ms", idle_timeout_ms, 1..=MAX_IDLE_TIMEOUT_MS)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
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
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Direction {
        Up = "up",
        Down = "down",
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Measured {
    pub waiting: u64,

    pub active: u64,

    // Of all replicas together, so two busy ones have 200.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<u64>,
}

impl Measured {
    pub fn total(&self) -> u64 {
        self.waiting.saturating_add(self.active)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Progress {
    Paused,

    Blocked { reason: String },

    Balanced,

    AtLimit { direction: Direction },

    // The load calls for a change, but has not for a whole window.
    Observing { direction: Direction },

    // The count already changed as much as it may for now.
    Limited { direction: Direction },

    // Scaling down waits for reports that are missing.
    Incomplete,

    Scaling,
}

impl fmt::Display for Progress {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Paused => formatter.write_str("paused"),
            Self::Blocked { reason } => write!(formatter, "blocked: {reason}"),
            Self::Balanced => formatter.write_str("balanced"),
            Self::AtLimit { direction } => write!(formatter, "at limit ({direction})"),
            Self::Observing { direction } => write!(formatter, "observing ({direction})"),
            Self::Limited { direction } => write!(formatter, "rate limited ({direction})"),
            Self::Incomplete => formatter.write_str("not scaling down while reports are missing"),
            Self::Scaling => formatter.write_str("scaling"),
        }
    }
}

// What the leader last saw. It is not stored, and another controller has none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AutoscaleStatus"))]
#[serde(deny_unknown_fields)]
pub struct Status {
    // At least this much, while reporters are missing.
    pub measured: Option<Measured>,

    // The replicas that the measured load needs, before the policy's bounds.
    pub target: Option<u16>,

    pub missing: Vec<Reporter>,

    pub progress: Progress,
}

impl Status {
    pub fn unmeasured(progress: Progress) -> Self {
        Self {
            measured: None,
            target: None,
            missing: Vec::new(),
            progress,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "AutoscaleDecision"))]
#[serde(deny_unknown_fields)]
pub struct Decision {
    pub request_id: RequestId,

    pub accepted_at: UnixMillis,

    pub policy_generation: u64,

    pub workload_generation: u64,

    pub previous_replicas: u16,

    pub desired_replicas: u16,

    pub measured: Measured,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Control {
    pub workload: WorkloadId,

    pub generation: u64,

    pub policy: Policy,

    pub mode: Mode,

    pub last_decision: Option<Decision>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct Inspection {
    #[serde(flatten)]
    pub control: Control,

    pub status: Option<Status>,

    pub queue: Option<queue::State>,

    pub queue_lifecycle: Option<ExecutionLifecycle>,

    pub http_lifecycle: Option<ExecutionLifecycle>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Action {
        Pause = "pause",
        Resume = "resume",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    pub request_id: RequestId,

    pub action: Action,
}
