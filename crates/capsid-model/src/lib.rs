pub mod access;
pub mod activity;
pub mod admission;
pub mod api;
pub mod autoscale;
mod binding;
pub mod bucket;
pub mod bundle;
pub mod ca;
pub mod certificate;
pub mod checkpoint;
pub mod cluster;
pub mod cluster_file;
mod conversion;
pub mod dataset;
pub mod dev;
pub mod drain;
pub mod durable;
pub mod edge;
pub mod egress;
mod error;
pub mod event;
pub mod execution;
pub mod failure;
pub mod fault;
pub mod files;
pub mod fork;
pub mod function;
pub mod gpu;
pub mod guest_api;
pub mod identity;
mod ids;
pub mod image;
mod instance;
pub mod issuer;
pub mod job;
pub mod keyring;
pub mod kind;
pub mod kms;
pub mod ledger;
pub mod load;
pub mod logs;
pub mod management;
pub mod metrics;
mod mounts;
pub mod oauth;
pub mod oidc;
mod operation;
pub mod placement;
pub mod pool;
mod ports;
pub mod price;
pub mod private_network;
pub mod profile;
pub mod project;
pub mod publication;
pub mod registry;
pub mod release;
pub mod relocation;
pub mod restart;
mod revision;
pub mod run;
mod runtime;
pub mod script;
mod secrets;
pub mod snapshot;
mod spec;
pub mod standby;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod time;
pub mod top;
pub mod usage;
mod valid;
pub mod versions;
pub mod volume;
mod web_url;
pub mod worker;
pub mod workload;
pub mod workspace;

use serde::{Deserialize, Serialize};

pub use capsid_protocol::{
    AttemptId, CheckpointId, DurableClassId, InstanceId, Name, RequestId, SecretId, SecretName,
    Selector, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    name::{DURABLE_KEY, IMAGE_ALIAS, NAME, SECRET_NAME, SELECTOR},
};
pub use egress::{Egress, EgressPolicy, EgressSelector, PolicyReference};
pub use error::{Error, Result};
pub use ids::{
    AgentId, AgentTag, ApiKeyId, AuthorityEpoch, AuthorityId, BackupId, BucketId, CallId,
    ClusterId, CredentialId, CustomObjectId, DatasetId, DiskStagingId, DurableId, EgressGrantId,
    EgressId, FaultId, FunctionId, HookId, IssuerId, JobGroupId, JobRunId, KindId, KmsKeyId,
    LeaseId, LeaseToken, LedgerId, LinkId, NetworkId, NodeId, OidcId, OperationId, PassId, PoolId,
    PreparationId, ProjectId, RelocationId, ReplicaId, ReporterEpoch, ReporterId, RevisionId,
    RouteId, ScriptId, ServiceId, SessionId, SharedAddressId, TicketId, TokenId, TransferId,
    UploadId, VolumeId, VolumeKeyId, WorkloadId,
};
pub use instance::{
    Attempt, Completion, DesiredState, Instance, ObservedState, ObservedStateKind, PendingReason,
    Sleep, SleepCopy, SleepReason, StartupStage, StopsFor,
};
pub use mounts::{VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest};
pub use operation::{Operation, OperationKind, OperationSource, OperationState};
pub use ports::PublishedPort;
pub use registry::RegistryReference;
pub use runtime::{ARCHITECTURE, OPERATING_SYSTEM, Resources, Runtime, RuntimeMode};
pub use secrets::{SecretBindings, SecretReference, restarts_on_change, validate_secret_bindings};
pub use spec::{
    ChildBudget, DEVTOOLS_RELAY_PORT, InstanceSpec, Launch, NamedCreation, PullPolicy, RunSpec,
    SCREEN_PORT, WAKE_WAIT_MS, process_defaults,
};
pub use valid::{Valid, Validate};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct IdempotentRequest {
    pub request_id: RequestId,
}

// no-slop-allow: require-deny-unknown-fields -- `#[serde(flatten)]` embeds it in `ProcessOnBoot`
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ProcessIdentity {
    pub pid: u32,

    pub start_ticks: u64,
}
