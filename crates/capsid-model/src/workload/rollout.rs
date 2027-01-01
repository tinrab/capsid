use capsid_core::{
    is_default, named_enum, one, range,
    units::{DAY_MS, MINUTE_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, NodeId, RequestId, RevisionId, Validate,
    error::{Error, Result},
    publication::{SPLIT_PERCENT, Split},
    time::UnixMillis,
    workload::MAX_REPLICAS,
};

const MIN_READY_TIMEOUT_MS: u64 = 100;

const MAX_READY_TIMEOUT_MS: u64 = 10 * MINUTE_MS;

const MAX_DRAIN_TIMEOUT_MS: u64 = 5 * MINUTE_MS;

const MAX_MIN_HEALTHY_MS: u64 = 10 * MINUTE_MS;

const MAX_PROGRESS_DEADLINE_MS: u64 = DAY_MS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Migration {
    pub node: NodeId,

    pub request_id: RequestId,
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum UpdateStrategy {
        #[default]
        Rolling = "rolling",
        StopBeforeStart = "stop_before_start",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct UpdateSettings {
    pub strategy: UpdateStrategy,

    pub ready_timeout_ms: u64,

    pub drain_timeout_ms: u64,

    // How many replicas a rolling update replaces at once.
    pub max_parallel: u16,

    // How many replicas an update replaces before it waits for
    // `capsid workload promote`.
    pub canary: u16,

    // The percentage of traffic the canaries take until promotion, instead of
    // their share of the replicas.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub canary_traffic: Option<u8>,

    // How long a new replica stays ready before it takes over.
    pub min_healthy_ms: u64,

    // An update that replaces no replica for this long fails; 0 for none.
    pub progress_deadline_ms: u64,

    // A failed update rolls the workload back to its last healthy revision.
    pub auto_revert: bool,
}

impl Default for UpdateSettings {
    fn default() -> Self {
        Self {
            strategy: UpdateStrategy::Rolling,
            ready_timeout_ms: MINUTE_MS,
            drain_timeout_ms: 5 * SECOND_MS,
            max_parallel: 1,
            canary: 0,
            canary_traffic: None,
            min_healthy_ms: 0,
            progress_deadline_ms: 0,
            auto_revert: false,
        }
    }
}

impl Validate for UpdateSettings {
    fn validate(&self) -> Result<()> {
        range::check(
            "ready_timeout_ms",
            self.ready_timeout_ms,
            MIN_READY_TIMEOUT_MS..=MAX_READY_TIMEOUT_MS,
        )?;
        range::check(
            "drain_timeout_ms",
            self.drain_timeout_ms,
            0..=MAX_DRAIN_TIMEOUT_MS,
        )?;
        range::check("max_parallel", self.max_parallel, 1..=MAX_REPLICAS)?;
        range::check("canary", self.canary, 0..=MAX_REPLICAS)?;

        if let Some(percent) = self.canary_traffic
            && (self.canary == 0 || !SPLIT_PERCENT.contains(&percent))
        {
            return Err(Error::invalid(format!(
                "canary_traffic must be between {} and {}, and needs canary above 0",
                SPLIT_PERCENT.start(),
                SPLIT_PERCENT.end()
            )));
        }

        if self.strategy == UpdateStrategy::StopBeforeStart && self.max_parallel > 1 {
            return Err(Error::invalid(
                "stop_before_start replaces one replica at a time; leave max_parallel at 1",
            ));
        }

        range::check(
            "min_healthy_ms",
            self.min_healthy_ms,
            0..=MAX_MIN_HEALTHY_MS,
        )?;

        let floor = self.ready_timeout_ms + self.min_healthy_ms;
        if self.progress_deadline_ms != 0
            && !(floor..=MAX_PROGRESS_DEADLINE_MS).contains(&self.progress_deadline_ms)
        {
            return Err(Error::invalid(format!(
                "progress_deadline_ms must be 0, or between {floor}, which is ready_timeout_ms plus min_healthy_ms, and {MAX_PROGRESS_DEADLINE_MS}"
            )));
        }
        Ok(())
    }
}

// Where the current update of a service stands, for the template generation
// it replaces replicas with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct UpdateStatus {
    pub template_generation: u64,

    pub revision: RevisionId,

    pub started_at: UnixMillis,

    // Replicas on the revision when the update last made progress.
    #[serde(default)]
    pub updated: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub promoted: bool,

    // The percentage of traffic the canaries take until promotion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub traffic: Option<u8>,

    pub state: UpdateState,

    // The failed update this one rolls back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverts: Option<Revert>,
}

impl UpdateStatus {
    pub fn new(template_generation: u64, revision: RevisionId, started_at: UnixMillis) -> Self {
        Self {
            template_generation,
            revision,
            started_at,
            updated: 0,
            deadline_at: None,
            promoted: false,
            traffic: None,
            state: UpdateState::Progressing,
            reverts: None,
        }
    }

    // The split routes follow: the canaries' share holds from the start of
    // the update until promotion, a failure, or the end.
    pub fn split(&self) -> Option<Split> {
        let percent = self.traffic?;
        (!self.promoted && matches!(self.state, UpdateState::Progressing | UpdateState::Paused))
            .then_some(Split {
                revision: self.revision,
                percent,
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum UpdateState {
    Progressing,

    // The canaries run the revision; the rest wait for promotion.
    Paused,

    Succeeded,

    Failed {
        reason: String,
    },

    // Failed; once no replica is mid-rollout, the workload rolls back to
    // `revision`.
    Reverting {
        reason: String,

        revision: RevisionId,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum UpdateStateKind {
        Progressing = "progressing",
        Paused = "paused",
        Succeeded = "succeeded",
        Failed = "failed",
        Reverting = "reverting",
    }
}

impl UpdateState {
    pub fn kind(&self) -> UpdateStateKind {
        match self {
            Self::Progressing => UpdateStateKind::Progressing,
            Self::Paused => UpdateStateKind::Paused,
            Self::Succeeded => UpdateStateKind::Succeeded,
            Self::Failed { .. } => UpdateStateKind::Failed,
            Self::Reverting { .. } => UpdateStateKind::Reverting,
        }
    }

    // No more replicas start on the revision.
    pub fn halted(&self) -> bool {
        matches!(
            self,
            Self::Paused | Self::Failed { .. } | Self::Reverting { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Revert {
    pub template_generation: u64,

    pub revision: RevisionId,

    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Selection {
    pub revision: RevisionId,

    pub run_request: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum UpdatePhase {
    Preparing {
        blocked: Option<String>,
    },

    Starting {
        // None while the candidate's worker gets the files it starts from.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        deadline_at: Option<UnixMillis>,

        // When the candidate first answered ready, while it must stay ready
        // for `min_healthy_ms`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ready_since: Option<UnixMillis>,
    },

    Switching,

    Draining {
        deadline_at: UnixMillis,
    },

    Retiring,

    Aborting {
        reason: String,
    },

    Succeeded,

    Failed {
        reason: String,
    },
}

impl UpdatePhase {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed { .. })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Rollout {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub migration: Option<Migration>,

    #[serde(default = "one::<u64>")]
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
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RollbackRequest {
    pub request_id: RequestId,

    pub revision: RevisionId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PromoteRequest {
    pub request_id: RequestId,
}

// Changes the canaries' share of traffic while the update waits for
// promotion.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct TrafficRequest {
    pub percent: u8,
}
