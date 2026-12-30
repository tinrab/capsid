use std::{collections::HashMap, fmt, slice, str::FromStr};

use capsid_host::secret::SealingKey;
use capsid_model::{
    ClusterId, ProjectId,
    offsite::{Backup, BackupName},
    versions,
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    error::{Error, Result},
    key::Key,
    repository::PIECE_BYTES,
};

const CLUSTER: &str = "cluster";

// Who shares equal pieces with each other: each project alone, and the cluster
// for its images and bundles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Space {
    Cluster,
    Project(ProjectId),
}

capsid_core::text_serde!(Space);

impl fmt::Display for Space {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cluster => formatter.write_str(CLUSTER),
            Self::Project(project) => project.fmt(formatter),
        }
    }
}

impl FromStr for Space {
    type Err = <ProjectId as FromStr>::Err;

    fn from_str(space: &str) -> Result<Self, Self::Err> {
        if space == CLUSTER {
            return Ok(Self::Cluster);
        }
        space.parse().map(Self::Project)
    }
}

// A file of the cluster, which the bucket has in pieces.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct File {
    pub space: Space,

    pub digest: ContentDigest,

    pub bytes: u64,

    // The digests of its pieces, each of `PIECE_BYTES` but the last; none for a
    // file that is one piece itself.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pieces: Vec<ContentDigest>,
}

impl File {
    pub(crate) fn new(
        space: Space,
        digest: ContentDigest,
        bytes: u64,
        pieces: Vec<ContentDigest>,
    ) -> Self {
        Self {
            space,
            digest,
            bytes,
            pieces: if bytes > PIECE_BYTES {
                pieces
            } else {
                Vec::new()
            },
        }
    }

    pub fn pieces(&self) -> &[ContentDigest] {
        match (self.bytes, self.pieces.as_slice()) {
            (0, _) => &[],
            (_, []) => slice::from_ref(&self.digest),
            (_, pieces) => pieces,
        }
    }
}

// Every file of a backup, by its space and digest.
#[derive(Debug, Clone, Default)]
pub struct Files(HashMap<(Space, ContentDigest), File>);

impl Files {
    pub fn get(&self, space: Space, digest: &ContentDigest) -> Option<&File> {
        self.0.get(&(space, digest.clone()))
    }

    pub fn insert(&mut self, file: File) {
        self.0.insert((file.space, file.digest.clone()), file);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &File> {
        self.0.values()
    }
}

// What the index of a backup starts with. Its files are in shards, which are
// files of the bucket too, so that a backup that changed little adds little.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Index {
    format: u32,

    pub cluster: ClusterId,

    pub backup: Backup,

    // The digest of the snapshot that belongs to it.
    pub snapshot: ContentDigest,

    pub shards: Vec<File>,

    // What `capsid install` recorded of the leader that made the backup, for the
    // host that takes its place.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<Value>,
}

impl Index {
    pub fn new(
        cluster: ClusterId,
        backup: Backup,
        snapshot: ContentDigest,
        shards: Vec<File>,
        host: Option<Value>,
    ) -> Self {
        Self {
            format: versions::OFFSITE,
            cluster,
            backup,
            snapshot,
            shards,
            host,
        }
    }

    pub(crate) fn seal(&self, key: &SealingKey) -> Result<Vec<u8>> {
        Key::new(key, Space::Cluster)
            .seal_index(&self.backup.name.to_string(), serde_json::to_vec(self)?)
    }

    pub(crate) fn open(key: &SealingKey, name: BackupName, sealed: &[u8]) -> Result<Self> {
        let opened = Key::new(key, Space::Cluster).open_index(&name.to_string(), sealed)?;
        let index: Self = serde_json::from_slice(&opened)?;
        check_format(index.format)?;
        if index.backup.name != name {
            return Err(Error::corrupt(format!(
                "the index of backup {name} is of another one"
            )));
        }
        Ok(index)
    }
}

pub(crate) fn check_format(format: u32) -> Result<()> {
    if format != versions::OFFSITE {
        return Err(Error::unsupported(format!(
            "the bucket has backups of format {format}, and this release reads {}",
            versions::OFFSITE
        )));
    }
    Ok(())
}
