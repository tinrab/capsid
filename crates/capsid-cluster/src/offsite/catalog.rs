use std::collections::BTreeMap;

use capsid_durable_storage::Object;
use capsid_error::{Error, Result};
use capsid_model::{
    DurableClassId, ShardId,
    ledger::{EntryHeader, SnapshotRef},
};
use capsid_offsite::{Files, Index, Repository, Space};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

// The copies of what only the workers have, which name files of the backup.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Catalog {
    // By shard.
    pub(crate) ledgers: BTreeMap<ShardId, LedgerCopy>,

    // The files of the cluster with the `ShardCopy` of each shard of each durable class.
    pub(crate) shards: BTreeMap<DurableClassId, BTreeMap<u16, ContentDigest>>,
}

// The objects of a durable shard, by name.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ShardCopy {
    pub(crate) objects: BTreeMap<String, ObjectCopy>,
}

// The commit that a copy of a durable object holds, and the file with its
// database.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ObjectCopy {
    pub(crate) object: Object,

    pub(crate) file: ContentDigest,
}

impl Catalog {
    pub(crate) async fn fetch(
        repository: &Repository,
        index: &Index,
        files: &Files,
    ) -> Result<Self> {
        let file = files.get(Space::Cluster, &index.catalog).ok_or_else(|| {
            Error::corrupt(format!(
                "backup {} doesn't have its own catalog",
                index.backup.name
            ))
        })?;
        Ok(serde_json::from_slice(&repository.read(file).await?)?)
    }
}

// The newest snapshot of a ledger's shard, whose digest names its file, and the
// entries after it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LedgerCopy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) snapshot: Option<SnapshotRef>,

    // One after another, with no gap. The first one may start before the end
    // of the snapshot.
    pub(crate) parts: Vec<Part>,
}

// The entries from the index `first` through `last`, as pages that the ledger
// answered. A shard that has the same `last` has all before it too, and one
// that lost entries since doesn't.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Part {
    pub(crate) first: u64,

    pub(crate) last: EntryHeader,

    pub(crate) file: ContentDigest,
}

impl LedgerCopy {
    // The first entry that the snapshot doesn't cover.
    pub(crate) fn first(&self) -> u64 {
        self.snapshot
            .as_ref()
            .map_or(1, |snapshot| snapshot.index + 1)
    }

    // The entry after the last one.
    pub(crate) fn next(&self) -> u64 {
        self.parts
            .last()
            .map_or_else(|| self.first(), |part| part.last.index + 1)
    }

    pub(crate) fn files(&self) -> impl Iterator<Item = &ContentDigest> {
        self.snapshot
            .iter()
            .map(|snapshot| &snapshot.digest)
            .chain(self.parts.iter().map(|part| &part.file))
    }
}
