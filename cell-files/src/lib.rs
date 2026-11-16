use std::{collections::BTreeMap, io};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod filesystem;
mod snapshot;
mod transfer;

pub use filesystem::{Owner, Root};
pub use snapshot::{Publication, Snapshot};

pub const VERSION: u32 = cell_protocol::copy::VERSION;

pub const MAX_ENTRIES: usize = 4096;

pub const MAX_BYTES: u64 = 256 * 1024 * 1024;

pub const MAX_PATH: usize = 4096;

pub const MAX_DEPTH: usize = 64;

pub const MAX_METADATA: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    pub path: Vec<u8>,

    pub node: Node,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Node {
    Directory {
        mode: u32,
    },

    File {
        mode: u32,

        bytes: u64,

        sha256: String,
    },

    Symlink {
        target: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tree {
    pub name: Vec<u8>,

    pub contents: bool,

    pub entries: Vec<Entry>,
}

impl Tree {
    pub fn validate(&self) -> io::Result<u64> {
        component(&self.name)?;
        if self.entries.is_empty() || self.entries.len() > MAX_ENTRIES {
            return Err(invalid("copy entry count is outside its limit"));
        }

        let mut entries: BTreeMap<&[u8], &Node> = BTreeMap::new();
        let mut bytes = 0_u64;
        let mut metadata = 0;
        for (index, entry) in self.entries.iter().enumerate() {
            relative(&entry.path, index == 0)?;
            if index == 0 && !entry.path.is_empty() {
                return Err(invalid("copy must start with its root entry"));
            }

            if index != 0 {
                let parent = entry
                    .path
                    .iter()
                    .rposition(|byte| *byte == b'/')
                    .map_or(&b""[..], |index| &entry.path[..index]);
                if !matches!(entries.get(parent), Some(Node::Directory { .. })) {
                    return Err(invalid("copy parent must be a preceding directory"));
                }
            }

            if entries.insert(entry.path.as_slice(), &entry.node).is_some() {
                return Err(invalid("duplicate copy entry"));
            }

            metadata += entry.path.len();
            match &entry.node {
                Node::Directory { mode } | Node::File { mode, .. } if *mode > 0o777 => {
                    return Err(invalid("copy modes cannot contain privileged bits"));
                }
                Node::File {
                    bytes: length,
                    sha256,
                    ..
                } => {
                    if !cell_protocol::digest::is_sha256_hex(sha256) {
                        return Err(invalid("invalid copy payload digest"));
                    }

                    bytes = bytes
                        .checked_add(*length)
                        .ok_or_else(|| invalid("copy byte count overflow"))?;
                }
                Node::Symlink { target } => {
                    if target.is_empty() || target.len() > MAX_PATH || target.contains(&0) {
                        return Err(invalid("invalid symbolic-link target"));
                    }

                    metadata += target.len();
                }
                _ => {}
            }
            if bytes > MAX_BYTES || metadata > MAX_METADATA {
                return Err(invalid("copy exceeds its payload or metadata budget"));
            }
        }

        if self.contents && !matches!(self.entries[0].node, Node::Directory { .. }) {
            return Err(invalid("only directories can be copied as contents"));
        }
        Ok(bytes)
    }

    pub fn identity(&self) -> io::Result<String> {
        Ok(format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(self).map_err(io::Error::other)?)
        ))
    }
}

pub(crate) fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub(crate) fn component(name: &[u8]) -> io::Result<()> {
    if name.is_empty()
        || name.len() > 255
        || name.contains(&0)
        || name.contains(&b'/')
        || matches!(name, b"." | b"..")
    {
        return Err(invalid("invalid copy path component"));
    }
    Ok(())
}

pub(crate) fn relative(path: &[u8], root: bool) -> io::Result<()> {
    if root && path.is_empty() {
        return Ok(());
    }

    if path.is_empty() || path.len() > MAX_PATH {
        return Err(invalid("invalid copy path length"));
    }

    let mut depth = 0;
    for name in path.split(|byte| *byte == b'/') {
        component(name)?;
        depth += 1;
    }

    if depth > MAX_DEPTH {
        return Err(invalid("copy path nesting limit exceeded"));
    }
    Ok(())
}

pub fn validate_copy_action(action: &cell_protocol::copy::Action) -> io::Result<()> {
    let path = match action {
        cell_protocol::copy::Action::Download { path }
        | cell_protocol::copy::Action::Upload { path, .. } => path,
    };
    if !path.starts_with(b"/")
        || path.len() > MAX_PATH
        || path.contains(&0)
        || path.split(|byte| *byte == b'/').any(|part| part == b"..")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "copy requires an absolute guest path without parent traversal",
        ));
    }

    if let cell_protocol::copy::Action::Upload { identity, .. } = action
        && !cell_protocol::digest::is_sha256_hex(identity)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid copy manifest identity",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod copy_action_tests {
    use cell_protocol::copy::Action;

    use super::*;

    #[test]
    fn test_request_validation_rejects_parent_traversal_nulls_relative_paths_and_invalid_upload_identity()
     {
        for path in [
            b"relative".as_slice(),
            b"/../escape",
            b"/one/../two",
            b"/bad\0name",
        ] {
            assert!(
                validate_copy_action(&Action::Download {
                    path: path.to_vec()
                })
                .is_err()
            );
        }
        for identity in ["A".repeat(64), "z".repeat(64), "a".repeat(63)] {
            assert!(
                validate_copy_action(&Action::Upload {
                    path: b"/valid".to_vec(),
                    identity
                })
                .is_err()
            );
        }
        assert!(
            validate_copy_action(&Action::Download {
                path: b"/raw-\xff".to_vec()
            })
            .is_ok()
        );
        assert!(
            validate_copy_action(&Action::Upload {
                path: b"/valid".to_vec(),
                identity: "a".repeat(64)
            })
            .is_ok()
        );
    }
}
