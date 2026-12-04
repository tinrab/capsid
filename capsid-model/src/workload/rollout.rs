use serde::{Deserialize, Serialize};

use crate::{InstanceId, NodeId, RequestId, RevisionId, one, time::BootTime};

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
