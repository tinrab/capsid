use capsid_core::encoding;
use serde::{Deserialize, Serialize};

use crate::{AttemptId, Error, ExitOutcome, Result};

pub const CHUNK: usize = 4096;

pub const BUFFER_BYTES: usize = 64 * 1024;

pub const MAX_ACTIVE: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    pub tty: bool,

    pub stdin: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
#[serde(deny_unknown_fields)]
pub struct Attach {
    pub version: u32,

    pub attempt_id: AttemptId,

    pub exec_id: String,

    pub offset: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Input {
    Data {
        #[serde(with = "encoding")]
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

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Rejection {
    Unknown,

    Busy,

    OffsetAhead,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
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
        bytes: Vec<u8>,
    },

    Exit {
        outcome: ExitOutcome,
    },

    Error {
        message: String,
    },
}
