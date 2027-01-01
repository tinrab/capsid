use std::{collections::BTreeSet, num::NonZeroU64};

use capsid_core::{
    is_default,
    units::{KIB, bytes_usize},
};
use capsid_protocol::{ContentDigest, workspace::RequiredMount};
use serde::{Deserialize, Serialize};

use crate::{
    Attempt, AttemptId, DesiredState, Instance, InstanceId, LedgerId, NodeId, ShardId, VolumeId,
    checkpoint::{Checkpoint, RestoreSource},
    cluster::WorkerSession,
    error::Result,
    ledger::{ListedShard, Parent},
    logs::RetainedLog,
    management::{self, Intent},
    pool::{Arm, Lease},
    private_network::ShardRoute,
    usage::Span,
    volume::Volume,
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

// What a worker has, for controllers that came back from an earlier state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inventory {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<Held>,

    // Those of the instances it was asked about that it had and removed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub removed: Vec<InstanceId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<Volume>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ledger_shards: Vec<HeldShard>,
}

// A ledger's shard that a worker keeps a replica of, by the newest route it got.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct HeldShard {
    pub id: ShardId,

    pub ledger: LedgerId,

    pub number: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Parent>,

    // Its parent ended and named it, which the state may not know that a restore
    // brought back.
    #[serde(default, skip_serializing_if = "is_default")]
    pub opened: bool,

    pub generation: u64,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sequencer: Option<NodeId>,

    pub replicas: Vec<NodeId>,

    // Those before them, unless the controller had recorded that the new ones
    // hold everything.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub previous: Vec<NodeId>,
}

impl HeldShard {
    // `listed` is the shard as the worker knows it from its ledger's list.
    pub fn of(ledger: LedgerId, route: &ShardRoute, listed: Option<&ListedShard>) -> Self {
        Self {
            id: route.id,
            ledger,
            number: route.number,
            note: listed.and_then(|listed| listed.note.clone()),
            parent: route.parent,
            opened: route.opened,
            generation: route.generation,
            sequencer: route.sequencer,
            replicas: route.replicas.clone(),
            previous: if route.settled {
                Vec::new()
            } else {
                route.previous.clone()
            },
        }
    }
}

// An instance that a worker has and didn't remove.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Held {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_attempt: Option<AttemptId>,

    pub desired: DesiredState,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub startup_workspaces: Vec<RequiredMount>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mounts: Vec<VolumeId>,

    // All that it has something of, the current one included.
    pub attempts: BTreeSet<AttemptId>,
}

impl Held {
    pub fn of(instance: &Instance, attempts: BTreeSet<AttemptId>) -> Self {
        Self {
            instance: instance.id,
            attempt: instance.attempt,
            previous_attempt: instance.previous_attempt,
            desired: instance.desired,
            startup_workspaces: instance.startup_workspaces.clone(),
            mounts: instance.spec.volumes().collect(),
            attempts,
        }
    }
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
