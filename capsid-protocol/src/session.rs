use capsid_core::{
    encoding, is_default, len_u64, named_enum,
    units::{DAY_MS, KIB, bytes_usize},
};
use serde::{Deserialize, Serialize};

use crate::{AttemptId, Error, ExitOutcome, Result, Signal};

pub const CHUNK: usize = bytes_usize(4 * KIB);

// What the guest keeps of the output that nobody has read.
pub const BUFFER_BYTES: usize = bytes_usize(64 * KIB);

// The most that one read of a command's output returns.
pub const MAX_READ: usize = bytes_usize(32 * KIB);

pub const MAX_TIMEOUT_MS: u64 = DAY_MS;

pub const MAX_ACTIVE: usize = 16;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Options {
    #[serde(default, skip_serializing_if = "is_default")]
    pub tty: bool,

    #[serde(default, skip_serializing_if = "is_default")]
    pub stdin: bool,

    // How long the command may run before the guest ends it, whether or not
    // anybody is connected.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl Options {
    pub fn validate(&self) -> Result<()> {
        if self
            .timeout_ms
            .is_some_and(|timeout| !(1..=MAX_TIMEOUT_MS).contains(&timeout))
        {
            return Err(Error::invalid(format!(
                "a command's timeout is 1 to {MAX_TIMEOUT_MS} ms"
            )));
        }
        Ok(())
    }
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
        signal: Signal,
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

        #[serde(default, skip_serializing_if = "is_default")]
        timed_out: bool,
    },

    Error {
        message: String,
    },
}

// What a command wrote from an offset on. The offsets count the bytes of both
// streams together.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "ExecOutput"))]
pub struct Output {
    // Past the offset asked for when the guest no longer keeps what lies
    // between.
    pub offset: u64,

    pub next: u64,

    #[serde(with = "encoding", default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub stdout: Vec<u8>,

    #[serde(with = "encoding", default, skip_serializing_if = "Vec::is_empty")]
    #[cfg_attr(feature = "schema", schemars(with = "String"))]
    pub stderr: Vec<u8>,

    // The guest ended the command at its time limit, or is about to.
    #[serde(default, skip_serializing_if = "is_default")]
    pub timed_out: bool,

    // Set once `next` is the end of the output.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit: Option<ExitOutcome>,
}

impl Output {
    // Adds what was read from `self.next` on.
    pub fn append(&mut self, read: Self) {
        self.next = read.next;
        self.stdout.extend(read.stdout);
        self.stderr.extend(read.stderr);
        self.timed_out = read.timed_out;
        self.exit = read.exit;
    }

    pub fn len(&self) -> usize {
        self.stdout.len() + self.stderr.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn validate(&self) -> Result<()> {
        if self.len() > MAX_READ || self.offset.checked_add(len_u64(self.len())) != Some(self.next)
        {
            return Err(Error::invalid("invalid bounds of a command's output"));
        }
        Ok(())
    }
}
