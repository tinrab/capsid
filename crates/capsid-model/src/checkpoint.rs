use std::{collections::BTreeSet, iter};

use capsid_core::{is_default, named_enum};
use capsid_protocol::{ContentDigest, checkpoint::Notice};
use serde::{Deserialize, Serialize};

use crate::{
    AttemptId, CheckpointId, InstanceId, InstanceSpec, NodeId, Operation, ProjectId, RequestId,
    Runtime, RuntimeMode, SecretId, VolumeId, WorkloadId, access::Principal, volume,
};

named_enum! {
    // What a capture does with the files that the guest's kernel has cached.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum PageCache {
        // Drops them if the sandbox stops, and keeps them if it runs on.
        #[default]
        Auto = "auto",
        Drop = "drop",
        Keep = "keep",
    }
}

impl PageCache {
    pub fn dropped(self, keep_running: bool) -> bool {
        match self {
            Self::Auto => !keep_running,
            Self::Drop => true,
            Self::Keep => false,
        }
    }
}

// How checkpoints of a sandbox are made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointSettings"))]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    #[serde(skip_serializing_if = "is_default")]
    pub page_cache: PageCache,

    // Has the hypervisor note which memory changes, so a capture takes only that.
    #[serde(skip_serializing_if = "is_default")]
    pub track_changes: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub size_bytes: u64,

    pub digest: ContentDigest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Compatibility {
    pub architecture: String,

    pub cpu_digest: ContentDigest,

    pub programs: Programs,
}

impl Compatibility {
    // Whether a sandbox saved here goes on after the host was updated to what
    // `other` says. The VMM promises that only for the same kernel, but a newer
    // one has worked, and nothing else brings the memory back.
    pub fn outlasts_update_to(&self, other: &Self) -> bool {
        let (
            Programs::Firecracker { host_kernel, vmm },
            Programs::Firecracker {
                host_kernel: newer_kernel,
                vmm: other_vmm,
            },
        ) = (&self.programs, &other.programs)
        else {
            return self == other;
        };
        self.architecture == other.architecture
            && self.cpu_digest == other.cpu_digest
            && vmm == other_vmm
            && release_numbers(host_kernel) <= release_numbers(newer_kernel)
    }

    // What a worker with `other` has that keeps it from restoring a checkpoint
    // of one with `self`.
    pub fn obstacle(&self, other: &Self) -> Option<&'static str> {
        if self.architecture != other.architecture || self.cpu_digest != other.cpu_digest {
            return Some("another CPU");
        }

        match (&self.programs, &other.programs) {
            (
                Programs::Firecracker { host_kernel, vmm },
                Programs::Firecracker {
                    host_kernel: other_kernel,
                    vmm: other_vmm,
                },
            ) => (host_kernel != other_kernel)
                .then_some("another kernel")
                .or_else(|| (vmm != other_vmm).then_some("another Firecracker")),
            (
                Programs::Gvisor { runsc, agent },
                Programs::Gvisor {
                    runsc: other_runsc,
                    agent: other_agent,
                },
            ) => (runsc != other_runsc)
                .then_some("another release of gVisor")
                .or_else(|| (agent != other_agent).then_some("another release of Capsid")),
            _ => Some("another runtime"),
        }
    }
}

// The numbers in a kernel's release, such as 6, 8, 0, and 45 of
// `6.8.0-45-generic`.
fn release_numbers(release: &str) -> Vec<u64> {
    release
        .split(|letter: char| !letter.is_ascii_digit())
        .filter_map(|number| number.parse().ok())
        .collect()
}

// What has to be the same where a checkpoint is restored as where it was
// captured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "runtime", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointPrograms"))]
pub enum Programs {
    Firecracker {
        host_kernel: String,

        vmm: Artifact,
    },

    // Its state holds nothing of the host's kernel.
    Gvisor {
        // Of `runsc` and the programs beside it.
        runsc: ContentDigest,

        agent: ContentDigest,
    },
}

impl Programs {
    pub fn runtime(&self) -> Runtime {
        match self {
            Self::Firecracker { .. } => Runtime::Firecracker,
            Self::Gvisor { .. } => Runtime::Gvisor,
        }
    }
}

// What a sandbox's memory refers to outside the checkpoint, which a restore has
// to find as it was.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "runtime", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointAttached"))]
pub enum Attached {
    Firecracker {
        kernel: Artifact,

        runtime_disk: Artifact,

        application: Artifact,
    },

    Gvisor,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub mode: RuntimeMode,

    pub version: u32,

    pub id: CheckpointId,

    pub project: ProjectId,

    pub instance: InstanceId,

    pub source_attempt: AttemptId,

    pub spec: InstanceSpec,

    pub compatibility: Compatibility,

    pub attached: Attached,

    // The checkpoint's files, once they are sealed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed: Option<SealedFiles>,

    // When each volume that an idle checkpoint leaves was last written, in the
    // order of the mounts. The guest's memory expects them unchanged, and
    // another sandbox may mount them meanwhile.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub left_volumes: Vec<Modified>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Modified {
    pub seconds: i64,

    pub nanoseconds: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct SealedFiles {
    pub memory: Artifact,

    // How much of its memory the guest used, which a wake fills again.
    pub used_memory_bytes: u64,

    // What the runtime needs besides the memory: the machine of a VM, or the
    // state of gVisor's kernel.
    pub state: Vec<Artifact>,

    pub private_disk: Artifact,

    // The copy of each mounted volume, in the order of the mounts; an idle
    // checkpoint leaves its volumes where they are and has none.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<Artifact>,
}

impl Manifest {
    // What a copy of the checkpoint takes, once its files are sealed.
    pub fn size_bytes(&self) -> u64 {
        self.sealed.as_ref().map_or(0, |sealed| {
            sealed
                .files()
                .fold(0, |total, file| total.saturating_add(file.size_bytes))
        })
    }
}

impl SealedFiles {
    // The memory, the state, the private disk, then each volume.
    pub fn files(&self) -> impl Iterator<Item = &Artifact> {
        iter::once(&self.memory)
            .chain(&self.state)
            .chain(iter::once(&self.private_disk))
            .chain(&self.volumes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointState"))]
pub enum State {
    Creating,

    // Its sandbox runs again, and forks start on the worker that holds it, while
    // its files are sealed there.
    Sealing,

    Captured,

    Ready,

    Restoring {
        request_id: RequestId,

        // None while the sandbox still stops for the restore.
        attempt: Option<AttemptId>,
    },

    Failed {
        error: String,

        source_running: bool,

        // An idle capture found the sandbox in use and left it alone.
        #[serde(default, skip_serializing_if = "is_default")]
        busy: bool,
    },

    Deleting,

    Deleted,
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum StateKind {
        Creating = "creating",
        Sealing = "sealing",
        Captured = "captured",
        Ready = "ready",
        Restoring = "restoring",
        Failed = "failed",
        Deleting = "deleting",
        Deleted = "deleted",
    }
}

impl State {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Creating => StateKind::Creating,
            Self::Sealing => StateKind::Sealing,
            Self::Captured => StateKind::Captured,
            Self::Ready => StateKind::Ready,
            Self::Restoring { .. } => StateKind::Restoring,
            Self::Failed { .. } => StateKind::Failed,
            Self::Deleting => StateKind::Deleting,
            Self::Deleted => StateKind::Deleted,
        }
    }
}

impl State {
    // Whether something still needs the files. The sealing ends with them.
    pub fn busy(&self) -> bool {
        matches!(
            self,
            Self::Creating | Self::Captured | Self::Restoring { .. } | Self::Deleting
        )
    }
}

named_enum! {
    // What a checkpoint is for, which decides what may become of it. All but
    // an operator's restore only into their own instance.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Purpose {
        // An operator's, which keeps its sandbox's volumes as they were.
        #[default]
        Kept = "kept",
        // A sandbox sleeps in it, or a durable one is idle in it.
        Sleep = "sleep",
        // The same, for idleness alone: a guest that is busy again by then
        // refuses the capture.
        Idle = "idle",
        // Its sandbox gives its memory to others on a worker that is short of
        // it: an idle one, which also refuses if it is busy again, and a busy one.
        Pressure = "pressure",
        Displaced = "displaced",
        // It takes its sandbox to another worker.
        Move = "move",
        // Its sandbox sleeps in it while the host is down.
        Reboot = "reboot",
        // Its sandbox runs on, and goes on from it elsewhere if its worker is
        // gone.
        Save = "save",
    }
}

impl Purpose {
    // Whether the sandbox stops in it, to go on from it before it runs again.
    // It leaves the volumes where they are.
    pub fn in_place(self) -> bool {
        match self {
            Self::Sleep
            | Self::Idle
            | Self::Pressure
            | Self::Displaced
            | Self::Move
            | Self::Reboot => true,
            Self::Kept | Self::Save => false,
        }
    }

    // Whether a guest that is busy refuses it.
    pub fn for_idleness(self) -> bool {
        matches!(self, Self::Idle | Self::Pressure)
    }

    // What the guest's programs hear before they stop; one that goes on at once
    // tells them nothing.
    pub fn notice(self) -> Option<Notice> {
        match self {
            Self::Save => None,
            Self::Pressure | Self::Displaced => Some(Notice::ForMemory),
            Self::Kept | Self::Sleep | Self::Idle | Self::Move | Self::Reboot => {
                Some(Notice::Plain)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    // Who asked for it; `None` for what the controller creates on its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_by: Option<Principal>,

    pub last_error: Option<String>,

    pub id: CheckpointId,

    pub project: ProjectId,

    pub name: Option<String>,

    pub instance: InstanceId,

    // The worker that captured it and keeps its files; the instance may move
    // on and leave them there.
    pub holder: NodeId,

    pub source_attempt: AttemptId,

    pub create_request: RequestId,

    pub state: State,

    pub manifest: Option<Manifest>,

    pub restores: Vec<AttemptId>,

    // The restore that fills new volumes on the worker its sandbox went to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_by: Option<AttemptId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export: Option<Export>,

    // The copy of it on another worker than the one that holds it, made for
    // its sandbox to wake there.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy: Option<Copied>,

    #[serde(default, skip_serializing_if = "is_default")]
    pub purpose: Purpose,

    // The capture paused the sandbox and let it go on, so it never stopped.
    #[serde(default, skip_serializing_if = "is_default")]
    pub keep_running: bool,

    // What was asked for this one in place of the sandbox's own setting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_cache: Option<PageCache>,

    // The volumes it mounted, in the order of its mounts, which a fork gets
    // copies of.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<volume::Spec>,

    // The secrets that its memory and its disk may hold.
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub secrets: BTreeSet<SecretId>,

    // The projects below may fork it and name it as a seed.
    #[serde(default, skip_serializing_if = "is_default")]
    pub shared: bool,

    // The workload replica it was taken of, which only forks or seeds: the
    // replica itself is never rolled back under its workload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<ReplicaOf>,
}

impl Checkpoint {
    // How many workers keep its files.
    pub fn places(&self) -> u64 {
        let copied = self
            .copy
            .as_ref()
            .is_some_and(|copy| copy.node != self.holder);
        if copied { 2 } else { 1 }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ShareRequest {
    pub shared: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ReplicaOf {
    pub workload: WorkloadId,

    pub ordinal: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Copied {
    pub node: NodeId,

    // The worker reported that it has all of it.
    #[serde(default, skip_serializing_if = "is_default")]
    pub whole: bool,
}

named_enum! {
    // A copy of a worker's checkpoint on the controllers, from which any
    // compatible worker can restore it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    #[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
    pub enum Export {
        Requested = "requested",
        Ready = "ready",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "schema", schemars(rename = "CheckpointCreateRequest"))]
pub struct CreateRequest {
    pub request_id: RequestId,

    pub instance: String,

    pub name: Option<String>,

    // The sandbox goes on after the capture instead of stopping.
    #[serde(default, skip_serializing_if = "is_default")]
    pub keep_running: bool,

    // In place of the sandbox's own setting.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_cache: Option<PageCache>,
}

#[derive(Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RestoreReply {
    pub checkpoint: Checkpoint,

    pub operation: Operation,
}

// Who reads a checkpoint from the worker that holds it: the workers of the
// attempts that restore it, and the one that gets a copy. Both ends find it in
// their route table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct CheckpointRoute {
    pub checkpoint: CheckpointId,

    pub holder: NodeId,

    pub readers: Vec<NodeId>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub copy: Option<Copied>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct RestoreSource {
    #[serde(default, skip_serializing_if = "is_default")]
    pub fork: bool,

    pub checkpoint: CheckpointId,

    pub source_attempt: AttemptId,

    // The new volumes of a fork, or of a sandbox that went to another worker,
    // in the order of its mounts, which the restore fills from the checkpoint
    // and publishes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fills: Vec<Fill>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct Fill {
    pub volume: VolumeId,

    // The allocation the volume's publication names.
    pub attempt: AttemptId,

    pub size_mib: u64,
}
