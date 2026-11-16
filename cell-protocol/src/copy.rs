use serde::{Deserialize, Serialize};

pub const VERSION: u32 = crate::VERSION;

pub const PORT: u32 = 1028;

pub const MAX_ACTIVE: usize = 2;

pub const DEADLINE_SECS: u64 = 300;

pub const MAX_HISTORY: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub version: u32,

    pub attempt_id: String,

    pub request_id: String,

    pub action: Action,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Download { path: Vec<u8> },

    Upload { path: Vec<u8>, identity: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub request_id: String,

    pub identity: String,

    pub entries: usize,

    pub bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Response {
    Ready,

    Complete { receipt: Receipt },

    Rejected { message: String },

    Uncertain { message: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ack {
    pub request_id: String,
}
