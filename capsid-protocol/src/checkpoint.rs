use capsid_core::{encoding, named_enum};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, CheckpointId};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Prepare {
        checkpoint: CheckpointId,

        // What the guest's programs are told. They hear nothing of a save, which
        // would otherwise fill the events they read.
        notice: Option<Notice>,

        // Whether what the programs wrote reaches the disks, for a guest that
        // may boot from them instead of its memory.
        flush: bool,

        // Whether the kernel drops the files it has cached, so the host can take
        // their memory back before the capture. They are flushed first.
        drop_cache: bool,
    },

    // A restored guest keeps the clock of its capture until the host sets it.
    Bind {
        checkpoint: CheckpointId,

        attempt: AttemptId,

        realtime_ns: u64,

        // The attempt belongs to another instance than the capture, so the
        // guest takes a new machine identity.
        #[serde(default)]
        fork: bool,

        // Random bytes from the host, which the guest mixes into its kernel's
        // pool, so a restore doesn't go on from its capture's random state.
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        entropy: Vec<u8>,
    },

    Resume {
        checkpoint: CheckpointId,
    },

    // Releases the source attempt's barrier, after a failed capture or one
    // that leaves the sandbox running (`captured`).
    Cancel {
        checkpoint: CheckpointId,

        captured: bool,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Notice {
        Plain = "plain",
        // The sandbox makes room for others, since its host is short of memory.
        ForMemory = "for_memory",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "CheckpointPhase"))]
    pub enum Phase {
        Preparing = "preparing",
        Quiesced = "quiesced",
        Bound = "bound",
        Running = "running",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointStatus"))]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub version: u32,

    pub checkpoint: CheckpointId,

    pub source_attempt: AttemptId,

    pub attempt: AttemptId,

    pub phase: Phase,

    // The memory that nothing uses, once a guest dropped its cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_mib: Option<u64>,
}
