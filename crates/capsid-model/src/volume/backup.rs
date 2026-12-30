use capsid_core::{
    named_enum, range,
    units::{MIB, SECOND_MS},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    BackupId, NodeId, ProjectId, RequestId, Validate, VolumeId, access::Principal, error::Result,
    job::schedule::Schedule, time::UnixMillis, volume::Spec,
};

// Manual and scheduled backups of one volume together.
pub const MAX_PER_VOLUME: u64 = 64;

const MAX_KEEP: u16 = 32;

// How long a guest keeps a volume frozen while its worker copies it.
pub const FREEZE_MS: u64 = 30 * SECOND_MS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,
    Ready,
    Failed { reason: String },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Creating = "creating",
        Ready = "ready",
        Failed = "failed",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Ready => StateKind::Ready,
            Self::Failed { .. } => StateKind::Failed,
        }
    }
}

// What a backup holds. Its pieces are shared with the other backups of its
// project, and one that has only zeros isn't stored.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "BackupContent"))]
#[serde(deny_unknown_fields)]
pub struct Content {
    // Lists the pieces.
    pub manifest: ContentDigest,

    // The length of the volume.
    pub bytes: u64,

    // What of it was ever written to, by pieces.
    pub written_bytes: u64,
}

// A copy of a volume's data on the controllers, from which any worker can
// create a volume.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Backup {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub id: BackupId,

    pub project: ProjectId,

    pub request_id: RequestId,

    pub name: Option<String>,

    pub volume: VolumeId,

    pub volume_name: String,

    // The worker that held the volume when the backup was requested.
    pub worker: NodeId,

    pub spec: Spec,

    pub scheduled: bool,

    pub requested_at: UnixMillis,

    pub taken_at: Option<UnixMillis>,

    // Once it is complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Content>,

    pub state: State,
}

impl Backup {
    // What it takes of the project's quota.
    pub fn written_mib(&self) -> u64 {
        self.content
            .as_ref()
            .map_or(0, |content| content.written_bytes.div_ceil(MIB))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    pub request_id: RequestId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

// Backups on a cron schedule, of which the newest `keep` stay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "BackupPolicy"))]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub schedule: String,

    pub keep: u16,
}

impl Policy {
    pub fn schedule(&self) -> Result<Schedule> {
        Schedule::create(&self.schedule, None)
    }
}

impl Validate for Policy {
    fn validate(&self) -> Result<()> {
        self.schedule()?;
        range::check("keep", self.keep, 1..=MAX_KEEP)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct PolicyRequest {
    pub policy: Option<Policy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RestoreRequest {
    pub request_id: RequestId,

    pub backup: String,

    // The worker for the new volume; by default the old volume's worker, or
    // any worker with room when that one is lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,

    // The new volume is at least as large as the old one and the backup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_mib: Option<u64>,
}

impl RestoreRequest {
    // The size of the volume that takes the place of `old`.
    pub fn restored_mib(&self, old: &Spec, backup: &Spec) -> u64 {
        old.size_mib
            .max(backup.size_mib)
            .max(self.size_mib.unwrap_or(0))
    }
}
