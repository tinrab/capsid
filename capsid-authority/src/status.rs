use std::fmt;

use capsid_raft::{MemberId, ServerState};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControllerRole {
    Leader,

    Candidate,

    Follower,

    Learner,

    Shutdown,
}

impl ControllerRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Leader => "leader",
            Self::Candidate => "candidate",
            Self::Follower => "follower",
            Self::Learner => "learner",
            Self::Shutdown => "shutdown",
        }
    }
}

impl From<ServerState> for ControllerRole {
    fn from(state: ServerState) -> Self {
        match state {
            ServerState::Leader => Self::Leader,
            ServerState::Candidate => Self::Candidate,
            ServerState::Follower => Self::Follower,
            ServerState::Learner => Self::Learner,
            ServerState::Shutdown => Self::Shutdown,
        }
    }
}

impl fmt::Display for ControllerRole {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerStatus {
    pub member: MemberId,

    pub role: ControllerRole,

    pub term: u64,

    pub leader: Option<MemberId>,

    pub voters: Vec<MemberId>,

    pub learners: Vec<MemberId>,

    pub last_log: Option<u64>,

    pub applied: Option<u64>,

    pub snapshot: Option<u64>,
}
