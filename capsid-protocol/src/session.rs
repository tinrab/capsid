use capsid_core::{
    encoding, named_enum,
    units::{KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, Error, ExitOutcome, Result};

pub const CHUNK: usize = bytes_usize(4 * KIB);

pub const BUFFER_BYTES: usize = bytes_usize(64 * KIB);

pub const MAX_ACTIVE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Options {
    pub tty: bool,

    pub stdin: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Size {
    pub rows: u16,

    pub columns: u16,
}

impl Size {
    pub fn validate(&self) -> Result<()> {
        if self.rows == 0 || self.columns == 0 {
            return Err(Error::invalid("terminal dimensions must be positive"));
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Attach {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub exec_id: String,

    pub offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "SessionInput"))]
pub enum Input {
    Data {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        bytes: Vec<u8>,
    },

    Resize {
        size: Size,
    },

    Eof,

    Signal {
        signal: i32,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "SessionRejection"))]
    pub enum Rejection {
        Unknown = "unknown",
        Busy = "busy",
        OffsetAhead = "offset_ahead",
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "SessionEvent"))]
pub enum Event {
    Rejected {
        reason: Rejection,
    },

    Attached,

    Gap {
        offset: u64,
    },

    Data {
        offset: u64,

        stderr: bool,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        bytes: Vec<u8>,
    },

    Exit {
        outcome: ExitOutcome,
    },

    Error {
        message: String,
    },
}
