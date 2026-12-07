use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, NodeId, RequestId, RevisionId,
    error::{Error, Result},
    one,
    time::{BootTime, UnixMillis},
    workload::MAX_REPLICAS,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Migration {
    pub node: NodeId,

    pub request_id: RequestId,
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

    // How many replicas a rolling update replaces at once.
    pub max_parallel: u16,

    // How many replicas an update replaces before it waits for
    // `capsid workload promote`.
    pub canary: u16,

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
            ready_timeout_ms: 60_000,
            drain_timeout_ms: 5_000,
            max_parallel: 1,
            canary: 0,
            min_healthy_ms: 0,
            progress_deadline_ms: 0,
            auto_revert: false,
        }
    }
}

impl UpdateSettings {
    pub fn validate(&self) -> Result<()> {
        if !(100..=600_000).contains(&self.ready_timeout_ms) || self.drain_timeout_ms > 300_000 {
            return Err(Error::invalid(
                "update readiness deadline must be 100..600000 ms and drain deadline 0..300000 ms",
            ));
        }

        if !(1..=MAX_REPLICAS).contains(&self.max_parallel) || self.canary > MAX_REPLICAS {
            return Err(Error::invalid(format!(
                "update max_parallel must be 1..{MAX_REPLICAS} and canary 0..{MAX_REPLICAS}"
            )));
        }

        if self.strategy == UpdateStrategy::StopBeforeStart && self.max_parallel > 1 {
            return Err(Error::invalid(
                "stop_before_start replaces one replica at a time; leave max_parallel at 1",
            ));
        }

        if self.min_healthy_ms > MAX_MIN_HEALTHY_MS {
            return Err(Error::invalid(format!(
                "update min_healthy_ms must be at most {MAX_MIN_HEALTHY_MS}"
            )));
        }

        let floor = self.ready_timeout_ms + self.min_healthy_ms;
        if self.progress_deadline_ms != 0
            && !(floor..=MAX_PROGRESS_DEADLINE_MS).contains(&self.progress_deadline_ms)
        {
            return Err(Error::invalid(format!(
                "update progress_deadline_ms must be 0 or {floor}..{MAX_PROGRESS_DEADLINE_MS}, at least the ready timeout plus min_healthy_ms"
            )));
        }
        Ok(())
    }
}

const MAX_MIN_HEALTHY_MS: u64 = 600_000;

const MAX_PROGRESS_DEADLINE_MS: u64 = 24 * 60 * 60 * 1000;

// Where the current update of a service stands, for the template generation
// it replaces replicas with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateStatus {
    pub template_generation: u64,

    pub revision: RevisionId,

    pub started: UnixMillis,

    // Replicas on the revision when the update last made progress.
    #[serde(default)]
    pub updated: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<UnixMillis>,

    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub promoted: bool,

    pub state: UpdateState,

    // The failed update this one rolls back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reverts: Option<Revert>,
}

impl UpdateStatus {
    pub fn new(template_generation: u64, revision: RevisionId, started: UnixMillis) -> Self {
        Self {
            template_generation,
            revision,
            started,
            updated: 0,
            deadline: None,
            promoted: false,
            state: UpdateState::Progressing,
            reverts: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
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

impl UpdateState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Progressing => "progressing",
            Self::Paused => "paused",
            Self::Succeeded => "succeeded",
            Self::Failed { .. } => "failed",
            Self::Reverting { .. } => "reverting",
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
#[serde(deny_unknown_fields)]
pub struct Revert {
    pub template_generation: u64,

    pub revision: RevisionId,

    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub revision: RevisionId,

    pub run_request: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum UpdatePhase {
    Preparing {
        blocked: Option<String>,
    },

    Starting {
        deadline: BootTime,

        // When the candidate first answered ready, while it must stay ready
        // for `min_healthy_ms`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ready_since: Option<BootTime>,
    },

    Switching,

    Draining {
        deadline: BootTime,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromoteRequest {
    pub request_id: RequestId,
}
