use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

capsid_core::uuid_id!(
    BackupId,
    NetworkId,
    ServiceId,
    NodeId,
    ClusterId,
    AgentId,
    WorkloadId,
    RevisionId,
    VolumeId,
    LedgerId,
    BucketId,
    UploadId,
    DatasetId,
    EgressGrantId,
    OperationId,
    ReplicaId,
    JobRunId,
    JobGroupId,
    PreparationId,
    TransferId,
    DiskStagingId,
    TicketId,
    PoolId,
    DurableId,
    FunctionId,
    CallId,
    ScriptId,
    LeaseId,
    ProjectId,
    TokenId,
    RelocationId,
    LeaseToken,
    ReporterId,
    ReporterEpoch,
    IssuerId,
    CredentialId,
    HookId,
    RouteId,
    ApiKeyId,
    KmsKeyId,
    AuthorityId,
    OidcId,
    SessionId,
    PassId,
    SharedAddressId,
    KindId,
    CustomObjectId,
    VolumeKeyId,
    FaultId,
);

#[cfg(feature = "sql")]
capsid_core::sql_text!(
    BackupId,
    NetworkId,
    ServiceId,
    NodeId,
    ClusterId,
    AgentId,
    WorkloadId,
    RevisionId,
    VolumeId,
    LedgerId,
    BucketId,
    UploadId,
    DatasetId,
    EgressGrantId,
    OperationId,
    ReplicaId,
    JobRunId,
    JobGroupId,
    PreparationId,
    TransferId,
    DiskStagingId,
    TicketId,
    PoolId,
    DurableId,
    FunctionId,
    CallId,
    ScriptId,
    LeaseId,
    ProjectId,
    TokenId,
    RelocationId,
    LeaseToken,
    ReporterId,
    ReporterEpoch,
    IssuerId,
    CredentialId,
    HookId,
    RouteId,
    ApiKeyId,
    KmsKeyId,
    AuthorityId,
    OidcId,
    SessionId,
    PassId,
    SharedAddressId,
    KindId,
    CustomObjectId,
    VolumeKeyId,
    FaultId,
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

impl SessionId {
    // The bearer form writes the ID without hyphens.
    pub fn simple(&self) -> String {
        self.0.simple().to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct AgentTag {
    pub id: AgentId,

    pub generation: NonZeroU64,
}
