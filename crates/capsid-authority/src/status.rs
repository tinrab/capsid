use capsid_core::named_enum;
use capsid_model::time::UnixMillis;
use capsid_raft::{MemberId, ServerState};
use serde::{Deserialize, Serialize};

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum ControllerRole {
        Leader = "leader",
        Candidate = "candidate",
        Follower = "follower",
        Learner = "learner",
        Shutdown = "shutdown",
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

    // When the state was restored or rebuilt, until somebody accepts it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held_since: Option<UnixMillis>,
}
