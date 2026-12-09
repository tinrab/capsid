use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

capsid_core::uuid_id!(
    BackupId,
    NetworkId,
    ServiceId,
    InstanceId,
    NodeId,
    ClusterId,
    AgentId,
    WorkloadId,
    RevisionId,
    VolumeId,
    LedgerId,
    WorkspaceId,
    WorkspaceAttachmentId,
    WorkspaceGrantId,
    AttemptId,
    CheckpointId,
    EgressGrantId,
    OperationId,
    ReplicaId,
    JobRunId,
    JobGroupId,
    PreparationId,
    RequestId,
    TransferId,
    DiskStagingId,
    TicketId,
    PoolId,
    DurableClassId,
    DurableId,
    ScriptId,
    LeaseId,
    ProjectId,
    TokenId,
    RelocationId,
    LeaseToken,
    ReporterId,
    ReporterEpoch,
    ObserverId,
    IssuerId,
    CredentialId,
    HookId,
);

impl ProjectId {
    // Every store has the `default` project under this fixed ID.
    pub const DEFAULT: Self = Self(Uuid::from_u128(1));
}

impl TokenId {
    // The bearer form writes the ID without hyphens.
    pub fn simple(&self) -> String {
        self.0.simple().to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentTag {
    pub id: AgentId,

    pub generation: NonZeroU64,
}

impl RequestId {
    pub fn internal() -> Self {
        Self::tagged(*Uuid::new_v4().as_bytes())
    }

    // The internal ID a step of `parent` takes, the same each time, so that a
    // step retried by a new controller leader repeats the same request.
    pub fn derived(parent: Self, step: &str) -> Self {
        let digest = Sha256::new()
            .chain_update(parent.0.as_bytes())
            .chain_update(step.as_bytes())
            .finalize();
        let mut bytes = [0_u8; 16];
        bytes.copy_from_slice(&digest[..16]);
        Self::tagged(bytes)
    }

    pub fn is_internal(self) -> bool {
        self.0.as_bytes()[..6] == *b"capsid" && self.0.as_bytes()[6] >> 4 == 8
    }

    // Marks the ID as the controller's own, which `is_internal` recognizes.
    fn tagged(mut bytes: [u8; 16]) -> Self {
        bytes[..6].copy_from_slice(b"capsid");
        bytes[6] = (bytes[6] & 0x0f) | 0x80;
        Self(Uuid::from_bytes(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_derived_request_ids_repeat_per_step_and_stay_internal() {
        let parent = RequestId::new();
        let stop = RequestId::derived(parent, "stop");
        assert_eq!(stop, RequestId::derived(parent, "stop"));
        assert_ne!(stop, RequestId::derived(parent, "remove"));
        assert_ne!(stop, RequestId::derived(RequestId::new(), "stop"));
        assert!(stop.is_internal());
    }
}
