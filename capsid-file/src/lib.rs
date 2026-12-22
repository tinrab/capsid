mod archive;
mod conversion;
mod error;
mod exchange;
mod filesystem;
pub mod operations;
mod snapshot;
mod transfer;

use std::collections::BTreeMap;

use capsid_core::{
    encoding,
    units::{MIB, bytes_usize},
};
use capsid_protocol::{
    ContentDigest,
    copy::{MAX_BYTES, MAX_ENTRIES, MAX_PATH},
    path,
};
use serde::{Deserialize, Serialize};

pub use error::{Error, Result};
pub use exchange::{Exchange, send_with_reply};
pub use filesystem::{Owner, Root};
pub use snapshot::{Durability, Publication, Snapshot};
pub use transfer::send_failure;

pub const MAX_DEPTH: usize = 64;

pub const MAX_METADATA: usize = bytes_usize(2 * MIB);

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
            return Err(Error::invalid("copy entry count is outside its limit"));
        }

        let mut entries: BTreeMap<&[u8], &Node> = BTreeMap::new();
        let mut bytes = 0_u64;
        let mut metadata = 0;
        for (index, entry) in self.entries.iter().enumerate() {
            validate_entry(entry, index == 0, &entries)?;
            if entries.insert(entry.path.as_slice(), &entry.node).is_some() {
                return Err(Error::invalid("duplicate copy entry"));
            }

            metadata += entry.metadata_bytes();
            if let Node::File { bytes: length, .. } = &entry.node {
                bytes = bytes
                    .checked_add(*length)
                    .ok_or_else(|| Error::invalid("copy byte count overflow"))?;
            }

            if bytes > MAX_BYTES || metadata > MAX_METADATA {
                return Err(Error::invalid(
                    "copy exceeds its payload or metadata budget",
                ));
            }
        }

        if self.contents && !matches!(self.entries[0].node, Node::Directory { .. }) {
            return Err(Error::invalid("only directories can be copied as contents"));
        }
        Ok(())
    }

    pub(crate) fn payload_bytes(&self) -> u64 {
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
        return Err(Error::invalid("copy must start with its root entry"));
    }

    if !root && !matches!(earlier.get(entry.split().0), Some(Node::Directory { .. })) {
        return Err(Error::invalid("copy parent must be a preceding directory"));
    }

    match &entry.node {
        Node::Directory { mode } | Node::File { mode, .. } if *mode > MAX_MODE => {
            Err(Error::invalid("copy modes cannot contain privileged bits"))
        }
        Node::Symlink { target }
            if target.is_empty() || target.len() > MAX_PATH || target.contains(&0) =>
        {
            Err(Error::invalid("invalid symbolic-link target"))
        }
        _ => Ok(()),
    }
}

pub(crate) fn component(name: &[u8]) -> Result<()> {
    if !path::is_component(name) {
        return Err(Error::invalid("invalid copy path component"));
    }
    Ok(())
}

pub(crate) fn relative(path: &[u8], root: bool) -> Result<()> {
    if root && path.is_empty() {
        return Ok(());
    }

    if path.is_empty() || path.len() > MAX_PATH {
        return Err(Error::invalid("invalid copy path length"));
    }

    let mut depth = 0;
    for name in path.split(|byte| *byte == b'/') {
        component(name)?;
        depth += 1;
    }

    if depth > MAX_DEPTH {
        return Err(Error::invalid("copy path nesting limit exceeded"));
    }
    Ok(())
}
