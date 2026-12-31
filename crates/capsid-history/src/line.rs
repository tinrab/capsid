use capsid_core::named_enum;
use serde::{Deserialize, Serialize};
use serde_json::Value;

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Stage {
        Invoke = "invoke",
        // It happened.
        Ok = "ok",
        // It certainly didn't.
        Fail = "fail",
        // Nobody knows.
        Info = "info",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Function {
        Read = "read",
        Write = "write",
        Swap = "cas",
        Delete = "delete",
        Range = "range",
        Add = "add",
        // A step of the test, by the process `nemesis`.
        Start = "start",
        Stop = "stop",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Nemesis {
        Nemesis = "nemesis",
    }
}

// A client, which has one operation at a time, or what disturbs the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum Process {
    Client(u64),
    Nemesis(Nemesis),
}

impl Process {
    pub const NEMESIS: Self = Self::Nemesis(Nemesis::Nemesis);
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Line {
    // Nanoseconds of one clock that only counts up.
    pub time: u64,

    #[serde(rename = "type")]
    pub stage: Stage,

    pub process: Process,

    #[serde(rename = "f")]
    pub function: Function,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,

    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub value: Value,

    // The replica that was asked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// Something that a test did to the database, such as a fault.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    pub step: u32,

    pub kind: String,

    pub target: String,

    // What the target was when the step started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hit: Option<String>,
}
