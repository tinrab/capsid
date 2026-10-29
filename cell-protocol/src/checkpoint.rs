//! Explicit guest quiescence and attempt rebinding around full VM snapshots.

use serde::{Deserialize, Serialize};

/// Guest checkpoint capability and control message version.
pub const VERSION: u32 = crate::VERSION;

/// Host-only control operations. IDs are unguessable checkpoint capabilities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    /// Freeze application processes and close their external attachments.
    Prepare {
        /// Checkpoint identity selected by the source host.
        checkpoint: String,
    },
    /// Authorize a restored guest under its new attempt while processes stay frozen.
    Bind {
        /// Capability retained in the captured guest memory.
        checkpoint: String,
        /// New attempt identity, also required in the request envelope.
        attempt: String,
    },
    /// Continue application processes after identity and services are ready.
    Resume {
        /// Checkpoint whose barrier this operation releases.
        checkpoint: String,
    },
    /// Abandon capture on the original attempt and continue its processes.
    Cancel {
        /// Checkpoint whose barrier this operation releases.
        checkpoint: String,
    },
}

/// Observed guest barrier state, independent of host checkpoint file publication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// Some processes may have stopped; capture is not yet authorized.
    Preparing,
    /// Application processes are stopped and the original attempt is still bound.
    Quiesced,
    /// A new attempt is bound, but application processes remain stopped.
    Bound,
    /// The barrier has been released under the indicated attempt.
    Running,
}

/// Bounded acknowledgement of a guest checkpoint operation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    /// Capability and message format version.
    pub version: u32,
    /// Checkpoint identity.
    pub checkpoint: String,
    /// Attempt that created the barrier.
    pub source_attempt: String,
    /// Attempt currently authorized by the guest.
    pub attempt: String,
    /// Actual barrier phase.
    pub phase: Phase,
}
