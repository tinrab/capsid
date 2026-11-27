use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControllerStatus {
    pub member: u64,

    pub role: String,

    pub term: u64,

    pub leader: Option<u64>,

    pub voters: Vec<u64>,

    pub learners: Vec<u64>,

    pub last_log: Option<u64>,

    pub applied: Option<u64>,

    pub snapshot: Option<u64>,
}
