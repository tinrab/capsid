use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    domain::{RequestId, restart::BootTime},
    workload::PublicationTarget,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authority {
    pub reporter: Uuid,

    pub epoch: Uuid,

    pub policy_generation: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Activity {
    pub target: PublicationTarget,

    pub active: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Report {
    pub authority: Authority,

    pub sequence: u64,

    pub queued: u64,

    pub active: u64,

    pub oldest_waiting_ms: Option<u64>,

    pub workers: Vec<Activity>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub report: Report,

    pub received_at: BootTime,

    pub observer: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Phase {
    Quiescing { deadline: BootTime },

    Idle,

    Cancelling { reason: String },

    Cancelled,

    Retiring { decision: RequestId },

    Completed,
}

impl Phase {
    pub fn terminal(&self) -> bool {
        matches!(self, Self::Cancelled | Self::Completed)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retirement {
    pub id: RequestId,

    pub target: PublicationTarget,

    pub policy_generation: u64,

    pub workload_generation: u64,

    pub authority: Authority,

    pub phase: Phase,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct State {
    pub authority: Option<Authority>,

    pub observation: Option<Observation>,

    pub retirement: Option<Retirement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Mutation {
    pub request_id: RequestId,

    pub operation: Operation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    Register {
        reporter: Uuid,
    },

    Replace {
        expected: Authority,

        reporter: Uuid,
    },

    Revoke {
        expected: Authority,
    },

    AcknowledgeIdle {
        authority: Authority,

        retirement: RequestId,

        target: PublicationTarget,
    },

    Cancel {
        retirement: RequestId,
    },

    AcknowledgeCancellation {
        authority: Authority,

        retirement: RequestId,

        target: PublicationTarget,
    },
}
