pub mod backup;
pub mod remote;

use std::{collections::BTreeMap, fmt};

use capsid_core::{files::FilesystemUse, is_default, named_enum, range, units::MIB};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, BackupId, CheckpointId, CustomObjectId, InstanceId, Name, NodeId, ProjectId,
    RequestId, Runtime, Validate, VolumeId, WorkloadId, WorkspaceId,
    access::Principal,
    error::{Error, Result},
    project::parse_mib,
    time::UnixMillis,
};

pub const MAX_PROVISIONING_JOBS: u64 = 2;

pub const PROVISIONER_MEMORY_MIB: u64 = 256;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    // The worker that holds it; by default, the one with the most free disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<NodeId>,

    pub request_id: RequestId,

    pub spec: Spec,

    // Fills the new volume from a backup, whose filesystem it takes. It is at
    // least as large as that one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backups: Option<backup::Policy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "VolumeGrowRequest"))]
#[serde(deny_unknown_fields)]
pub struct GrowRequest {
    pub request_id: RequestId,

    pub size_mib: u64,
}

impl Validate for GrowRequest {
    fn validate(&self) -> Result<()> {
        check_size_mib(self.size_mib)
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Inspection {
    pub volume: Volume,

    pub instances: Vec<InstanceId>,

    pub runs: Vec<RequestId>,

    #[serde(default)]
    pub workloads: Vec<WorkloadId>,

    pub workspaces: Vec<WorkspaceId>,

    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backups: Vec<backup::Backup>,

    // The backup this volume was filled from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restored_from: Option<backup::Backup>,

    // The object of a kind that owns it, which it goes with.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<CustomObjectId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

// How full a volume was when a sandbox that mounts it last said so.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "VolumeUsage"))]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub measured_at: UnixMillis,

    pub filesystem: FilesystemUse,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "ListedVolume"))]
#[serde(deny_unknown_fields)]
pub struct Listed {
    pub volume: Volume,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Ownership {
    Available,

    Reserved { attempt: AttemptId },

    Starting { attempt: AttemptId },

    Running { attempt: AttemptId },

    Uncertain { attempt: AttemptId },

    Removed,
}

const MIN_SIZE_MIB: u64 = 32;

// 1 TiB.
const MAX_SIZE_MIB: u64 = MIB;

const MIN_QUOTA_SIZE_MIB: u64 = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "VolumeSpec"))]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub name: Name,

    pub size_mib: u64,

    pub uid: u32,

    pub gid: u32,

    #[serde(default)]
    pub filesystem: Filesystem,

    #[serde(default)]
    pub runtime: Runtime,
}

impl Spec {
    pub fn equals_but_for_size(&self, other: &Self) -> bool {
        let Self {
            name,
            size_mib: _,
            uid,
            gid,
            filesystem,
            runtime,
        } = self;
        *name == other.name
            && *uid == other.uid
            && *gid == other.gid
            && *filesystem == other.filesystem
            && *runtime == other.runtime
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Filesystem {
        #[default]
        Ext4 = "ext4",
        Ext4Quota = "ext4_quota",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Creating,

    Ready,

    Failed { reason: String },

    Deleting,

    Removed,

    // Its worker was declared lost, or lacks it after a restore; only its
    // backups remain.
    Lost,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Creating = "creating",
        Ready = "ready",
        Failed = "failed",
        Deleting = "deleting",
        Removed = "removed",
        Lost = "lost",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Ready => StateKind::Ready,
            Self::Failed { .. } => StateKind::Failed,
            Self::Deleting => StateKind::Deleting,
            Self::Removed => StateKind::Removed,
            Self::Lost => StateKind::Lost,
        }
    }
}

impl fmt::Display for State {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Failed { reason } => write!(formatter, "failed: {reason}"),
            state => formatter.write_str(state.kind().as_str()),
        }
    }
}

// The volume a sandbox of a durable class, or a replica of a stateful
// workload, owns: made on its first start and mounted at `path`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub size_mib: u64,

    pub path: String,

    #[serde(default)]
    pub uid: u32,

    #[serde(default)]
    pub gid: u32,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backups: Option<backup::Policy>,

    // The program can make its content again, so a replica whose worker is gone
    // starts on another one with an empty volume.
    #[serde(default, skip_serializing_if = "is_default")]
    pub rebuild: bool,
}

impl Claim {
    // The spec of the volume named `name` that this claim makes.
    pub fn volume(&self, name: Name, runtime: Runtime) -> Spec {
        Spec {
            name,
            size_mib: self.size_mib,
            uid: self.uid,
            gid: self.gid,
            filesystem: Filesystem::default(),
            runtime,
        }
    }
}

impl Validate for Claim {
    fn validate(&self) -> Result<()> {
        check_size_mib(self.size_mib)?;
        if !self.path.starts_with('/') {
            return Err(Error::invalid("a volume claim's path is absolute"));
        }

        if let Some(backups) = &self.backups {
            backups.validate()?;
            if self.rebuild {
                return Err(Error::invalid(
                    "a volume with rebuild = true starts empty on another worker, so it takes no backups",
                ));
            }
        }
        Ok(())
    }
}

// What a replica may do without: all of its volumes, since each of its claims has
// `rebuild`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "RebuildableVolumes"))]
#[serde(deny_unknown_fields)]
pub struct Rebuild {
    // Another replica takes its place soon after its worker is out of reach, so it
    // runs only while that worker reaches a controller.
    #[serde(default, skip_serializing_if = "is_default")]
    pub leased: bool,

    // Where it mounts a volume that took the place of others, and of how many.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub replaced: BTreeMap<String, u32>,
}

// The replica of a stateful workload that a volume belongs to. A workload
// deployed again under the same name takes its volumes back by this record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Owner {
    pub workload: Name,

    pub claim: Name,

    pub ordinal: u16,
}

impl Owner {
    // The name of the owned volume: `WORKLOAD-CLAIM-ORDINAL`.
    pub fn volume_name(&self) -> Result<Name> {
        Ok(Name::create(format!(
            "{}-{}-{}",
            self.workload, self.claim, self.ordinal
        ))?)
    }
}

// Where a new volume's data comes from instead of a fresh filesystem.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Source {
    // The allocation this one moves from.
    Volume {
        id: VolumeId,
    },

    Backup {
        id: BackupId,

        // Lists the pieces that fill the volume.
        manifest: ContentDigest,
    },

    // A fork's copy of a volume its checkpoint holds, which the fork's
    // restore fills and publishes in place of a fresh filesystem.
    Checkpoint {
        id: CheckpointId,
        mount: u16,
    },
}

// A move of a volume to another worker: the new allocation imports the old
// one's data through the controllers, takes over its name, and the old one is
// deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Moving {
    pub to: VolumeId,

    pub export: Export,

    pub purpose: Purpose,
}

named_enum! {
    // What a new allocation of a volume is for.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Purpose {
        // It takes over the name, and the old allocation goes.
        Move = "move",
        // The same, filled from a backup: the stopped instances that mount the old
        // allocation mount the new one once it is ready.
        Restore = "restore",
        // A spare that takes over only when the sandbox that mounts the volume is
        // handed over to its worker.
        Spare = "spare",
    }
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Export {
        Requested = "requested",
        Ready = "ready",
    }
}

// A volume whose file is still smaller than its size. The file grows when a
// sandbox that mounts it next starts from its image.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Growth {
    // The size the file has.
    pub from_mib: u64,

    // Why the last try failed, such as for want of room on the worker.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Volume {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub worker: NodeId,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<Source>,

    // A backup the controllers asked this volume's worker to take.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup: Option<BackupId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backups: Option<backup::Policy>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moving: Option<Moving>,

    // Why the last move failed; a drain leaves such a volume to the operator.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub move_error: Option<String>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<Owner>,

    // Nothing finds it by name or mounts it: the copy of a volume made ahead of
    // a handover, or after one, the original until the sandbox has landed, and what
    // a replica that starts elsewhere with an empty one left behind.
    #[serde(default, skip_serializing_if = "is_default")]
    pub spare: bool,

    // How many others the replica that owns it had before, whose data it lacks.
    #[serde(default, skip_serializing_if = "is_default")]
    pub replaced: u32,

    pub id: VolumeId,

    pub project: ProjectId,

    pub request_id: RequestId,

    pub attempt: AttemptId,

    pub spec: Spec,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub growing: Option<Growth>,

    // It had little room left when a sandbox that mounts it last said so.
    #[serde(default, skip_serializing_if = "is_default")]
    pub nearly_full: bool,

    pub state: State,
}

impl Volume {
    // Raises the size, unless the volume has it already.
    pub fn grow(&mut self, size_mib: u64) {
        if size_mib <= self.spec.size_mib {
            return;
        }

        // Docker's volumes are directories, which nothing limits.
        if self.spec.runtime != Runtime::Docker {
            self.growing = Some(Growth {
                from_mib: self.file_mib(),
                error: None,
            });
        }

        self.spec.size_mib = size_mib;
    }

    // The size its file has.
    pub fn file_mib(&self) -> u64 {
        self.growing
            .as_ref()
            .map_or(self.spec.size_mib, |growth| growth.from_mib)
    }
}

impl Validate for Spec {
    fn validate(&self) -> Result<()> {
        check_size_mib(self.size_mib)?;
        if self.uid == u32::MAX || self.gid == u32::MAX {
            return Err(Error::invalid(format!(
                "a volume's uid and gid are below {}",
                u32::MAX
            )));
        }

        if self.runtime == Runtime::Host {
            return Err(Error::unsupported(
                "the host runtime has no block devices for volumes",
            ));
        }

        if self.runtime == Runtime::Docker
            && (self.uid != 0 || self.gid != 0 || self.filesystem != Filesystem::Ext4)
        {
            return Err(Error::invalid(
                "docker volumes start root-owned and support no filesystem options",
            ));
        }

        if self.filesystem == Filesystem::Ext4Quota
            && (self.uid != 0 || self.gid != 0 || self.size_mib < MIN_QUOTA_SIZE_MIB)
        {
            return Err(Error::invalid(format!(
                "quota storage requires at least {MIN_QUOTA_SIZE_MIB} MiB and root ownership"
            )));
        }
        Ok(())
    }
}

fn check_size_mib(size_mib: u64) -> Result<()> {
    range::check("size_mib", size_mib, MIN_SIZE_MIB..=MAX_SIZE_MIB)?;
    Ok(())
}

// A volume size, written as a quota size is.
pub fn parse_size(value: &str) -> Result<u64> {
    let size = parse_mib(value)?;
    check_size_mib(size)?;
    Ok(size)
}
