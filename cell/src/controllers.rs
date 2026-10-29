//! Status of the controller group that accepts every controller change.

use serde::{Deserialize, Serialize};

/// One member's view of the controller group.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    /// This member.
    pub member: u64,
    /// `leader`, `follower`, `candidate`, `learner`, or `shutdown`.
    pub role: String,
    /// Current Raft term.
    pub term: u64,
    /// Current leader, if known.
    pub leader: Option<u64>,
    /// Voting members.
    pub voters: Vec<u64>,
    /// Non-voting members catching up.
    pub learners: Vec<u64>,
    /// Last entry in this member's log.
    pub last_log: Option<u64>,
    /// Last entry applied to `controller.db`.
    pub applied: Option<u64>,
    /// Last entry covered by the latest snapshot.
    pub snapshot: Option<u64>,
}
