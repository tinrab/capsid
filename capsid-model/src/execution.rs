use std::num::NonZeroU64;

use capsid_core::units::{KIB, bytes_usize};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    Attempt, AttemptId, Instance,
    checkpoint::{Checkpoint, RestoreSource},
    cluster::WorkerSession,
    error::Result,
    logs::RetainedLog,
    management::{self, Intent},
    pool::{Arm, Lease},
    usage::Span,
    worker::WorkerRecord,
};

pub const MAX_COMMAND_BYTES: usize = bytes_usize(64 * KIB);

// The instances that may run on one worker at a time.
pub const ACTIVE_CAPACITY: u64 = 1024;

// The instances one worker keeps, stopped ones included. Only this one is also
// checked by the worker, which hears of a stop later than the controller and
// must not refuse what the controller accepted.
pub const KEPT_CAPACITY: u64 = 8 * ACTIVE_CAPACITY;

pub const HISTORY_CAPACITY: u64 = 16;

pub const COLLECTION_BATCH: usize = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Command {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<Intent>,

    // Captures and removals of this instance's checkpoints, which live on
    // the worker that ran it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<RestoreSource>,

    // The claim that holds this pool member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arm: Option<Arm>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collect: Vec<AttemptId>,

    pub protocol: u32,

    pub sequence: NonZeroU64,

    pub instance: Instance,

    pub attempts: Vec<Attempt>,
}

impl Command {
    pub fn receipt(&self) -> Result<Receipt> {
        Ok(Receipt {
            sequence: self.sequence,
            digest: ContentDigest::of(&serde_json::to_vec(self)?),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Delivery {
    pub session: WorkerSession,

    pub command: Command,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub sequence: NonZeroU64,

    pub digest: ContentDigest,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Completion {
    pub application: RetainedLog,

    pub serial: RetainedLog,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Observation {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub management: Vec<management::Observation>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub checkpoints: Vec<Checkpoint>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lease: Option<Lease>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub collected: Vec<WorkerRecord>,

    pub sequence: NonZeroU64,

    pub command_sequence: NonZeroU64,

    pub instance: Instance,

    pub ownership: Option<WorkerRecord>,

    // When the attempt held the worker's resources; `None` before it does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<Span>,

    pub completion: Option<Completion>,
}
