mod error;
mod filesystem;
mod snapshot;
mod transfer;

use std::collections::BTreeMap;

use cell_protocol::{ContentDigest, copy::MAX_PATH, encoding};
use serde::{Deserialize, Serialize};

pub use error::{Error, Result};
pub use filesystem::{Owner, Root};
pub use snapshot::{Publication, Snapshot};

pub const MAX_ENTRIES: usize = 4096;

pub const MAX_BYTES: u64 = 256 * 1024 * 1024;

pub const MAX_DEPTH: usize = 64;

pub const MAX_METADATA: usize = 2 * 1024 * 1024;

const MAX_NAME: usize = 255;

const MAX_MODE: u32 = 0o777;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Entry {
    #[serde(with = "encoding")]
    pub path: Vec<u8>,

    pub node: Node,
}

impl Entry {
    fn metadata_bytes(&self) -> usize {
        self.path.len()
            + match &self.node {
                Node::Symlink { target } => target.len(),
                _ => 0,
            }
    }

    fn split(&self) -> (&[u8], &[u8]) {
        match self.path.iter().rposition(|byte| *byte == b'/') {
            Some(index) => (&self.path[..index], &self.path[index + 1..]),
            None => (b"", &self.path),
        }
    }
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

        digest: ContentDigest,
    },

    Symlink {
        #[serde(with = "encoding")]
        target: Vec<u8>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tree {
    #[serde(with = "encoding")]
    pub name: Vec<u8>,

    pub contents: bool,

    pub entries: Vec<Entry>,
}

impl Tree {
    pub fn validate(&self) -> Result<()> {
        component(&self.name)?;
        if self.entries.is_empty() || self.entries.len() > MAX_ENTRIES {
            return Err(Error::Invalid("copy entry count is outside its limit"));
        }

        let mut entries: BTreeMap<&[u8], &Node> = BTreeMap::new();
        let mut bytes = 0_u64;
        let mut metadata = 0;
        for (index, entry) in self.entries.iter().enumerate() {
            validate_entry(entry, index == 0, &entries)?;
            if entries.insert(entry.path.as_slice(), &entry.node).is_some() {
                return Err(Error::Invalid("duplicate copy entry"));
            }

            metadata += entry.metadata_bytes();
            if let Node::File { bytes: length, .. } = &entry.node {
                bytes = bytes
                    .checked_add(*length)
                    .ok_or(Error::Invalid("copy byte count overflow"))?;
            }

            if bytes > MAX_BYTES || metadata > MAX_METADATA {
                return Err(Error::Invalid(
                    "copy exceeds its payload or metadata budget",
                ));
            }
        }

        if self.contents && !matches!(self.entries[0].node, Node::Directory { .. }) {
            return Err(Error::Invalid("only directories can be copied as contents"));
        }
        Ok(())
    }

    pub fn payload_bytes(&self) -> u64 {
        self.entries
            .iter()
            .map(|entry| match entry.node {
                Node::File { bytes, .. } => bytes,
                _ => 0,
            })
            .sum()
    }

    pub fn identity(&self) -> Result<ContentDigest> {
        Ok(ContentDigest::of(&serde_json::to_vec(self)?))
    }
}

fn validate_entry(entry: &Entry, root: bool, earlier: &BTreeMap<&[u8], &Node>) -> Result<()> {
    relative(&entry.path, root)?;
    if root && !entry.path.is_empty() {
        return Err(Error::Invalid("copy must start with its root entry"));
    }

    if !root && !matches!(earlier.get(entry.split().0), Some(Node::Directory { .. })) {
        return Err(Error::Invalid("copy parent must be a preceding directory"));
    }

    match &entry.node {
        Node::Directory { mode } | Node::File { mode, .. } if *mode > MAX_MODE => {
            Err(Error::Invalid("copy modes cannot contain privileged bits"))
        }
        Node::Symlink { target }
            if target.is_empty() || target.len() > MAX_PATH || target.contains(&0) =>
        {
            Err(Error::Invalid("invalid symbolic-link target"))
        }
        _ => Ok(()),
    }
}

pub(crate) fn component(name: &[u8]) -> Result<()> {
    if name.is_empty()
        || name.len() > MAX_NAME
        || name.contains(&0)
        || name.contains(&b'/')
        || matches!(name, b"." | b"..")
    {
        return Err(Error::Invalid("invalid copy path component"));
    }
    Ok(())
}

pub(crate) fn relative(path: &[u8], root: bool) -> Result<()> {
    if root && path.is_empty() {
        return Ok(());
    }

    if path.is_empty() || path.len() > MAX_PATH {
        return Err(Error::Invalid("invalid copy path length"));
    }

    let mut depth = 0;
    for name in path.split(|byte| *byte == b'/') {
        component(name)?;
        depth += 1;
    }

    if depth > MAX_DEPTH {
        return Err(Error::Invalid("copy path nesting limit exceeded"));
    }
    Ok(())
}
