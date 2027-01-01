use capsid_core::{
    named_enum, range,
    units::{DAY_MS, SECOND_MS},
};
use serde::{Deserialize, Serialize};

use crate::{
    InstanceId, LedgerId, Name, NodeId, RequestId, Validate, VolumeId, WorkloadId, error::Result,
    time::UnixMillis,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct DrainRequest {
    pub request_id: RequestId,

    pub timeout_ms: u64,
}

impl Validate for DrainRequest {
    fn validate(&self) -> Result<()> {
        range::check("timeout_ms", self.timeout_ms, SECOND_MS..=DAY_MS)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Mode {
    Enabled,

    Draining { deadline_at: UnixMillis },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub node: NodeId,

    pub request_id: RequestId,

    pub mode: Mode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Blocker {
    RemovingInstance {
        instance: InstanceId,
    },

    DirectInstance {
        instance: InstanceId,
    },

    // An instance that was created with a `node` rule for this worker.
    Pinned {
        instance: InstanceId,
    },

    // A sleeping sandbox that no other worker could take: its memory needs the
    // same CPU and the same programs.
    Asleep {
        instance: InstanceId,
    },

    // A sandbox the drain moves to another worker, or what one left here until
    // it has landed.
    Moving {
        instance: InstanceId,
    },

    // A pool member that someone claimed, which may finish its lease.
    Lease {
        instance: InstanceId,
    },

    // A function's sandbox, which may finish the call that it runs.
    Call {
        instance: InstanceId,
    },

    Job {
        instance: InstanceId,

        active: bool,
    },

    Volume {
        volume: VolumeId,
    },

    // A volume the drain moves to another worker.
    MovingVolume {
        volume: VolumeId,
    },

    PendingRun {
        request_id: RequestId,
    },

    // A ledger with shards whose replicas, or whose last replicas until their
    // new sequencer settles, include this worker.
    Ledger {
        ledger: LedgerId,

        name: Name,

        shards: usize,

        // Of one of them.
        reason: String,
    },

    // A replica the drain moves once its workload's disruption budget
    // allows.
    Budget {
        workload: WorkloadId,

        instance: InstanceId,

        reason: String,
    },

    // The bytes of bucket objects, which the drain copies to other workers.
    Objects {
        blobs: u64,

        bytes: u64,

        // No other worker can hold them.
        alone: bool,
    },

    // An edge that clients still reach at a shared address.
    Edge {
        address: Name,

        connections: u64,

        // No other edge has the address, so this one keeps it.
        alone: bool,

        reason: String,
    },

    Service {
        workload: WorkloadId,

        instance: InstanceId,

        progressing: bool,

        reason: String,
    },
}

impl Blocker {
    fn requires_operator(&self) -> bool {
        matches!(
            self,
            Self::DirectInstance { .. }
                | Self::Asleep { .. }
                | Self::Pinned { .. }
                | Self::Volume { .. }
                | Self::Service {
                    progressing: false,
                    ..
                }
                | Self::Job { active: false, .. }
                | Self::Edge { alone: true, .. }
                | Self::Objects { alone: true, .. }
        )
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Phase {
        Enabled = "enabled",
        Draining = "draining",
        Blocked = "blocked",
        DeadlineExceeded = "deadline_exceeded",
        Drained = "drained",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub node: NodeId,

    pub policy: Option<Policy>,

    pub submission: Option<RequestId>,

    pub phase: Phase,

    pub blockers: Vec<Blocker>,
}

impl Inspection {
    pub fn create(
        node: NodeId,
        policy: Option<Policy>,
        blockers: Vec<Blocker>,
        now: UnixMillis,
    ) -> Self {
        let mut inspection = Self {
            node,
            policy,
            submission: None,
            phase: Phase::Enabled,
            blockers: Vec::new(),
        };
        inspection.block(blockers, now);
        inspection
    }

    // Adds blockers that a drain of this node waits for. Nothing blocks a node
    // that isn't drained.
    pub fn block(&mut self, blockers: Vec<Blocker>, now: UnixMillis) {
        let Some(Policy {
            mode: Mode::Draining { deadline_at },
            ..
        }) = &self.policy
        else {
            return;
        };
        self.blockers.extend(blockers);
        self.phase = if self.blockers.is_empty() {
            Phase::Drained
        } else if now >= *deadline_at {
            Phase::DeadlineExceeded
        } else if self.blockers.iter().any(Blocker::requires_operator) {
            Phase::Blocked
        } else {
            Phase::Draining
        };
    }
}
