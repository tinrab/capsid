use capsid_core::named_enum;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Command {
    pub database: String,

    #[serde(with = "capsid_core::encoding")]
    pub changeset: Vec<u8>,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Outcome {
        Applied = "applied",
        Rejected = "rejected",
    }
}
