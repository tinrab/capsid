use serde::{Deserialize, Serialize};

pub const VERSION: u32 = crate::VERSION;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Prepare { checkpoint: String },

    Bind { checkpoint: String, attempt: String },

    Resume { checkpoint: String },

    Cancel { checkpoint: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Preparing,

    Quiesced,

    Bound,

    Running,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Status {
    pub version: u32,

    pub checkpoint: String,

    pub source_attempt: String,

    pub attempt: String,

    pub phase: Phase,
}
