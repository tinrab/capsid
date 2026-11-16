use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use crate::{
    domain::{AgentTag, Attempt, AttemptId, ClusterId, Instance, NodeId},
    error::Result,
    logs::RetainedLog,
    management::remote::Intent,
    worker::WorkerRecord,
};

pub const MAX_COMMAND_BYTES: usize = 64 * 1024;

pub const ACTIVE_CAPACITY: i64 = 128;

pub fn command_receipt(command: &Command) -> Result<Receipt> {
    use sha2::{Digest, Sha256};
    Ok(Receipt {
        sequence: command.sequence,
        digest: format!("{:x}", Sha256::digest(serde_json::to_vec(command)?)),
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<Intent>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collect: Vec<AttemptId>,

    pub protocol: u32,

    pub sequence: NonZeroU64,

    pub instance: Instance,

    pub attempts: Vec<Attempt>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub agent: AgentTag,

    pub controller_epoch: NonZeroU64,

    pub command: Command,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub sequence: NonZeroU64,

    pub digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub application: RetainedLog,

    pub serial: RetainedLog,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<crate::management::remote::Observation>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collected: Vec<WorkerRecord>,

    pub sequence: NonZeroU64,

    pub command_sequence: NonZeroU64,

    pub instance: Instance,

    pub ownership: Option<WorkerRecord>,

    pub completion: Option<Completion>,
}
