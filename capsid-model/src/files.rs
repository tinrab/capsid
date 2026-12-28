use capsid_core::{encoding, is_default, len_u64, named_enum, units::MIB};
use capsid_protocol::fs;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, Validate,
    error::{Error, Result},
    time::UnixMillis,
};

// The largest file that a link carries.
pub const MAX_LINKED_BYTES: u64 = 256 * MIB;

// One operation on the files of a running sandbox. Each is safe to send again:
// a write lands the same bytes at the same offset, and `parents` and
// `missing_ok` accept a directory that is there or a path that is gone.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FsRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_attempt: Option<AttemptId>,

    pub operation: FsOperation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum FsOperation {
    Stat {
        path: String,

        #[serde(default, skip_serializing_if = "is_default")]
        follow: bool,
    },

    List {
        path: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        after: Option<String>,
    },

    Read {
        path: String,

        offset: u64,

        length: u64,
    },

    Write {
        path: String,

        offset: u64,

        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        data: Vec<u8>,

        create: bool,

        truncate: bool,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,
    },

    Set {
        path: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        times: Option<fs::Times>,
    },

    Mkdir {
        path: String,

        parents: bool,
    },

    Remove {
        path: String,

        recursive: bool,

        missing_ok: bool,
    },

    Rename {
        from: String,

        to: String,
    },
}

impl FsOperation {
    // The guest's form of the operation, and the bytes that follow it.
    pub fn into_guest(self) -> (fs::Operation, Vec<u8>) {
        match self {
            Self::Stat { path, follow } => (fs::Operation::Stat { path, follow }, Vec::new()),
            Self::List { path, after } => (fs::Operation::List { path, after }, Vec::new()),
            Self::Read {
                path,
                offset,
                length,
            } => (
                fs::Operation::Read {
                    path,
                    offset,
                    length,
                },
                Vec::new(),
            ),
            Self::Write {
                path,
                offset,
                data,
                create,
                truncate,
                mode,
            } => (
                fs::Operation::Write {
                    path,
                    offset,
                    length: len_u64(data.len()),
                    create,
                    truncate,
                    mode,
                },
                data,
            ),
            Self::Set {
                path,
                mode,
                size,
                times,
            } => (
                fs::Operation::Set {
                    path,
                    mode,
                    size,
                    times,
                },
                Vec::new(),
            ),
            Self::Mkdir { path, parents } => (fs::Operation::Mkdir { path, parents }, Vec::new()),
            Self::Remove {
                path,
                recursive,
                missing_ok,
            } => (
                fs::Operation::Remove {
                    path,
                    recursive,
                    missing_ok,
                },
                Vec::new(),
            ),
            Self::Rename { from, to } => (fs::Operation::Rename { from, to }, Vec::new()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum FsReply {
    Stat {
        entry: fs::Entry,
    },

    // `next` is what to pass as `after` for the next page, if any.
    Listed {
        entries: Vec<fs::Entry>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<String>,
    },

    // `end` says the file ends with `data`.
    Read {
        #[serde(with = "encoding")]
        #[cfg_attr(feature = "schema", schemars(with = "String"))]
        data: Vec<u8>,

        end: bool,
    },

    Done,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Direction {
        Download = "download",
        Upload = "upload",
    }
}

// Asks for a URL that carries one file of a sandbox in one direction, for
// programs that hold no credential, such as curl in an agent's shell.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateFileLink {
    pub direction: Direction,

    pub path: String,
}

impl Validate for CreateFileLink {
    fn validate(&self) -> Result<()> {
        fs::validate_path(&self.path)?;
        if self.path.ends_with('/') {
            return Err(Error::invalid(
                "a link carries one file, whose path has no `/` at its end",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct FileLink {
    pub url: String,

    pub expires_at: UnixMillis,
}

// What a link's upload wrote.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Uploaded {
    pub bytes: u64,
}
