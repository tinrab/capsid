use std::time::Duration;

use capsid_core::{Category, is_default, named_enum, units::MIB};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    path::{self, is_absolute},
};

// The permission bits a mode may set.
pub const MAX_MODE: u32 = 0o7777;

// The most a read returns or a write takes in one operation.
pub const MAX_DATA_BYTES: u64 = MIB;

// How long one operation may take, its data included.
pub const DEADLINE: Duration = Duration::from_secs(60);

// What a page of a listing's entries may take in the reply's frame, which
// holds 64 KiB.
pub const MAX_PAGE_BYTES: usize = 48 * 1024;

// An operation on the files of a running sandbox, through the guest's copy
// service. A write's bytes follow the request, and a read's follow the reply.
// Paths are absolute, and resolve inside the sandbox's root.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Operation {
    // With `follow`, a final symlink is followed inside the sandbox.
    Stat {
        path: String,

        #[serde(default, skip_serializing_if = "is_default")]
        follow: bool,
    },

    // The entries of a directory in name order, a page at a time, from the
    // first name after `after`.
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

        length: u64,

        create: bool,

        truncate: bool,

        // The permission bits of a file the write creates.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,
    },

    // Changes what is given of a file's permission bits, its size, and its
    // times, following a final symlink inside the sandbox.
    Set {
        path: String,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        mode: Option<u32>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<u64>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        times: Option<Times>,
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

impl Operation {
    pub fn validate(&self) -> Result<()> {
        let paths: &[&String] = match self {
            Self::Stat { path, .. }
            | Self::List { path, .. }
            | Self::Set { path, .. }
            | Self::Read { path, .. }
            | Self::Write { path, .. }
            | Self::Mkdir { path, .. }
            | Self::Remove { path, .. } => &[path],
            Self::Rename { from, to } => &[from, to],
        };
        for path in paths {
            if !is_absolute(path.as_bytes()) || path.split('/').any(|part| part == "..") {
                return Err(Error::invalid(format!(
                    "a file path is absolute, at most {} bytes, and has no `..`",
                    path::MAX_BYTES
                )));
            }
        }

        if let Self::List {
            after: Some(after), ..
        } = self
            && !path::is_component(after.as_bytes())
        {
            return Err(Error::invalid("a listing continues after one name"));
        }

        match self {
            Self::Write {
                mode: Some(mode), ..
            }
            | Self::Set {
                mode: Some(mode), ..
            } if *mode > MAX_MODE => Err(Error::invalid(format!(
                "a mode sets permission bits, at most {MAX_MODE:o}"
            ))),
            Self::Set {
                mode: None,
                size: None,
                times: None,
                ..
            } => Err(Error::invalid(
                "a set changes a file's mode, size, or times",
            )),
            Self::Read { length, .. } | Self::Write { length, .. } if *length > MAX_DATA_BYTES => {
                Err(Error::invalid(format!(
                    "a read or write moves at most {MAX_DATA_BYTES} bytes"
                )))
            }
            Self::Remove { path, .. } | Self::Rename { from: path, .. }
                if path.trim_matches('/').is_empty() =>
            {
                Err(Error::invalid(
                    "the root directory can't be removed or renamed",
                ))
            }
            Self::Rename { to, .. } if to.trim_matches('/').is_empty() => Err(Error::invalid(
                "nothing can be renamed to the root directory",
            )),
            _ => Ok(()),
        }
    }

    // The bytes that follow the request.
    pub fn sent_bytes(&self) -> u64 {
        match self {
            Self::Write { length, .. } => *length,
            _ => 0,
        }
    }
}

// A file's access and modification times, in milliseconds since the Unix
// epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Times {
    pub accessed_ms: i64,

    pub modified_ms: i64,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    #[cfg_attr(feature = "schema", schemars(rename = "EntryKind"))]
    pub enum Kind {
        File = "file",
        Directory = "directory",
        Symlink = "symlink",
        Other = "other",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub name: String,

    // The name isn't UTF-8, and `name` replaces the bytes it can't show, so
    // it can't name the entry in another operation.
    #[serde(default, skip_serializing_if = "is_default")]
    pub lossy: bool,

    pub kind: Kind,

    pub size: u64,

    pub mode: u32,

    pub uid: u32,

    pub gid: u32,

    pub modified_ms: i64,

    // Where a symlink points.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    Stat {
        entry: Entry,
    },

    // `next` is the name to pass as `after` for the next page, if any.
    Listed {
        entries: Vec<Entry>,

        #[serde(default, skip_serializing_if = "Option::is_none")]
        next: Option<String>,
    },

    // `length` bytes follow; `end` says the file ends with them.
    Read {
        length: u64,

        end: bool,
    },

    Done,

    Failed {
        failure: Category,

        reason: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stat(path: &str) -> Operation {
        Operation::Stat {
            path: path.into(),
            follow: false,
        }
    }

    #[test]
    fn test_operations_take_absolute_paths_without_parent_steps() {
        assert!(stat("/etc/hosts").validate().is_ok());
        for path in ["etc/hosts", "/etc/../root", "/a\0b", ""] {
            assert!(stat(path).validate().is_err(), "{path}");
        }
    }

    #[test]
    fn test_operations_refuse_the_root_and_oversized_data() {
        let remove = |path: &str| Operation::Remove {
            path: path.into(),
            recursive: true,
            missing_ok: false,
        };
        assert!(remove("/").validate().is_err());
        assert!(remove("//").validate().is_err());
        assert!(remove("/tmp/x").validate().is_ok());
        let rename = Operation::Rename {
            from: "/tmp/x".into(),
            to: "/".into(),
        };
        assert!(rename.validate().is_err());
        let read = Operation::Read {
            path: "/big".into(),
            offset: 0,
            length: MAX_DATA_BYTES + 1,
        };
        assert!(read.validate().is_err());
        let list = Operation::List {
            path: "/".into(),
            after: Some("a/b".into()),
        };
        assert!(list.validate().is_err());
        let set = |mode, size| Operation::Set {
            path: "/work/x".into(),
            mode,
            size,
            times: None,
        };
        assert!(set(Some(0o4755), None).validate().is_ok());
        assert!(set(Some(0o10000), None).validate().is_err());
        assert!(set(None, Some(0)).validate().is_ok());
        assert!(set(None, None).validate().is_err());
    }
}
