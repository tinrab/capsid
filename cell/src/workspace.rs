//! Durable shared-workspace intent and independent storage and mount observations.

use serde::{Deserialize, Serialize};

use crate::domain::{
    AttemptId, InstanceId, RequestId, VolumeId, WorkspaceAttachmentId, WorkspaceGrantId,
    WorkspaceId,
};

pub use cell_protocol::workspace::{Access, Quota};

pub(crate) mod data;
mod declarations;
pub(crate) mod gateway;
pub(crate) mod runtime;
pub(crate) mod storage;

pub use declarations::{Mount, MountRequest};

/// A ready guest may restore required mounts before its application is running.
pub(crate) fn client_ready(instance: &crate::domain::Instance) -> bool {
    matches!(
        instance.observed,
        crate::domain::ObservedState::Running { .. }
            | crate::domain::ObservedState::Pending {
                stage: crate::domain::StartupStage::Workspaces,
                ..
            }
    )
}

/// Reserved mount of the storage service's exclusively owned backing volume.
pub const STORAGE_TARGET: &str = "/storage";
/// Total retained workspace records, including removal tombstones.
pub const MAX_WORKSPACES: usize = 512;
/// New operations stop before consuming receipts reserved for detach and removal.
pub const MAX_NEW_REQUESTS: usize = 4096;
/// Maximum receipts including one cleanup operation per original allocation.
pub const MAX_REQUESTS: usize = 3 * MAX_NEW_REQUESTS;
/// Reserved bytes for a workspace's root-owned server files and metadata.
pub const METADATA_BYTES: u64 = 4 * 1024 * 1024;

/// Create one workspace on an ordinary storage job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateRequest {
    /// Stable operation identity across lost responses.
    pub request_id: RequestId,
    /// Operator name, reserved until deletion is confirmed.
    pub name: String,
    /// Storage job name or immutable instance identity, pinned on acceptance.
    pub storage: String,
    /// Hard byte and inode limits.
    pub quota: Quota,
}

/// Attach an existing workspace to one execution attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AttachRequest {
    /// Stable operation identity across lost responses.
    pub request_id: RequestId,
    /// Target instance name or immutable identity, pinned on acceptance.
    pub instance: String,
    /// Reject a request after an execution replacement.
    pub expected_attempt: AttemptId,
    /// Normal path beneath the reserved workspace directory.
    pub target: String,
    /// Storage-side permissions, independent of guest mount flags.
    pub access: Access,
}

/// Cleanup policy for an attachment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DetachMode {
    /// Flush and unmount before revoking the storage grant. Busy mounts remain pending.
    Graceful,
    /// Revoke server access before guest cleanup, including an uncooperative guest.
    Revoke,
}

/// Stable attachment cleanup request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DetachRequest {
    /// Stable operation identity across lost responses.
    pub request_id: RequestId,
    /// Whether revocation precedes or follows guest cleanup.
    pub mode: DetachMode,
}

/// Stable explicit workspace deletion request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoveRequest {
    /// Stable operation identity across lost responses.
    pub request_id: RequestId,
}

/// Storage materialization independent of the lifetime of its writers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// Identity and quota are reserved; storage has not confirmed creation.
    Creating,
    /// The storage service confirmed the directory and quota.
    Ready,
    /// Protected references are gone and deletion intent is durable.
    Deleting {
        /// Original removal receipt.
        request: RequestId,
    },
    /// The storage service confirmed deletion. The identity remains a tombstone.
    Removed {
        /// Original removal receipt.
        request: RequestId,
    },
}

/// Durable workspace record. No raw backing path or credential is exposed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Workspace {
    /// Identity that survives name reuse and execution replacement.
    pub id: WorkspaceId,
    /// Original creation receipt.
    pub creation_request: RequestId,
    /// Operator name, retained in the tombstone for inspection.
    pub name: String,
    /// Storage job identity, independent of its current boot.
    pub storage: InstanceId,
    /// Exclusively attached backing volume, pinned before materialization.
    pub volume: VolumeId,
    /// Unique unprivileged UID on this storage service.
    pub uid: u32,
    /// Immutable hard allocation limits.
    pub quota: Quota,
    /// Last authoritative materialization observation.
    pub state: State,
    /// Bounded diagnostic for blocked progress.
    pub blocked: Option<String>,
}

/// Desired mount lifecycle, separate from observations at either endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Intent {
    /// Maintain the logical attachment across execution replacements.
    Attached,
    /// Clean up with the original receipt and policy.
    Detached {
        /// Original cleanup receipt.
        request: RequestId,
        /// Cleanup ordering.
        mode: DetachMode,
    },
}

/// Authority retained while a storage grant could still admit operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Grant {
    /// Writer admission is reserved, but no storage command has been issued.
    Reserved,
    /// Persisted before issuing a grant to this storage boot.
    Granting {
        /// Storage execution whose response may be lost.
        storage_attempt: AttemptId,
    },
    /// Storage confirmed the grant for this boot.
    Active {
        /// Storage execution owning the grant.
        storage_attempt: AttemptId,
    },
    /// Revocation was issued; the writer reservation remains held.
    Revoking {
        /// Storage execution that must confirm revocation.
        storage_attempt: AttemptId,
    },
    /// Storage confirmed rejection of future operations or its execution terminated.
    Revoked,
}

/// Guest mount observation. It cannot prove storage-side revocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MountState {
    /// The guest has not confirmed the intended mount.
    Pending,
    /// Mount intent was persisted before issuing a guest operation.
    Mounting,
    /// The expected grant is mounted at the pinned target.
    Mounted,
    /// Open handles prevent ordinary unmount.
    Busy,
    /// The guest confirmed cleanup, or its execution terminated.
    Detached,
    /// The mount failed or its transport is unavailable. References remain protected.
    Failed,
}

/// A fresh grant for one guest boot. Old observations cannot change a replacement.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    /// Never reused, including when the same logical attachment recovers.
    pub id: WorkspaceGrantId,
    /// Monotonic generation within the logical attachment.
    pub generation: u64,
    /// Exact guest execution allowed to use the grant.
    pub attempt: AttemptId,
    /// Storage authority independent of guest mount state.
    pub grant: Grant,
    /// Mount observation for this execution.
    pub mount: MountState,
}

/// One retained execution-scoped grant and logical mount.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Attachment {
    /// Grant and mount identity, never reused for another execution.
    pub id: WorkspaceAttachmentId,
    /// Original attach receipt.
    pub creation_request: RequestId,
    /// Workspace identity independent of its name.
    pub workspace: WorkspaceId,
    /// Target instance identity.
    pub instance: InstanceId,
    /// Execution checked at initial acceptance; replays never resolve its selector again.
    pub creation_attempt: AttemptId,
    /// Reserved guest mount target.
    pub target: String,
    /// Immutable storage-side access.
    pub access: Access,
    /// Desired lifecycle.
    pub intent: Intent,
    /// Current execution-scoped grant and mount observations.
    pub execution: Execution,
    /// Bounded diagnostic for blocked progress.
    pub blocked: Option<String>,
}

impl Attachment {
    /// Whether deletion or target reuse must still preserve this attachment.
    pub fn protects_files(&self) -> bool {
        self.intent == Intent::Attached
            || self.execution.grant != Grant::Revoked
            || self.execution.mount != MountState::Detached
    }
}

/// Workspace allocation and all retained attachment receipts.
#[derive(Debug, Serialize, Deserialize)]
pub struct Inspection {
    /// Pending acquisition requests that pin this allocation.
    pub runs: Vec<RequestId>,
    /// Retained workload declarations that pin this allocation, including queued jobs.
    pub workloads: Vec<crate::domain::WorkloadId>,
    /// Persistent allocation.
    pub workspace: Workspace,
    /// Live references and retained cleanup records.
    pub attachments: Vec<Attachment>,
}
