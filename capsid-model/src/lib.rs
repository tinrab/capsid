pub mod access;
pub mod activity;
pub mod admission;
pub mod api;
pub mod autoscale;
pub mod bundle;
pub mod checkpoint;
pub mod cluster;
pub mod drain;
pub mod durable;
mod egress;
mod error;
pub mod event;
pub mod execution;
pub mod failure;
pub mod identity;
pub mod image;
mod instance;
pub mod issuer;
pub mod job;
pub mod keyring;
pub mod ledger;
pub mod logs;
pub mod management;
mod mounts;
mod name;
mod operation;
pub mod placement;
pub mod pool;
mod ports;
pub mod private_network;
pub mod profile;
pub mod project;
pub mod publication;
mod reference;
pub mod relocation;
pub mod restart;
mod revision;
pub mod run;
mod runtime;
pub mod script;
mod secrets;
pub mod snapshot;
mod spec;
#[cfg(test)]
mod testing;
pub mod time;
pub mod usage;
mod valid;
pub mod versions;
pub mod volume;
pub mod worker;
pub mod workload;
pub mod workspace;

use serde::{Deserialize, Serialize};

pub use capsid_protocol::{
    AgentId, AgentTag, AttemptId, BackupId, CheckpointId, ClusterId, CredentialId, DiskStagingId,
    DurableClassId, DurableId, EgressGrantId, HookId, InstanceId, IssuerId, JobGroupId, JobRunId,
    LeaseId, LeaseToken, LedgerId, NetworkId, NodeId, ObserverId, OperationId, PoolId,
    PreparationId, ProjectId, RelocationId, ReplicaId, ReporterEpoch, ReporterId, RequestId,
    RevisionId, ScriptId, ServiceId, TicketId, TokenId, TransferId, VolumeId, WorkloadId,
    WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
};
pub use egress::{EgressPolicy, PolicyReference};
pub use error::{Category, Error, Result};
pub use instance::{
    Attempt, Completion, DesiredState, Instance, ObservedState, PendingReason, StartupStage,
};
pub use mounts::{VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest};
pub use name::{DURABLE_KEY, IMAGE_ALIAS, NAME, Name, SECRET_NAME, SELECTOR};
pub use operation::{Operation, OperationKind, OperationSource, OperationState};
pub use ports::PublishedPort;
pub use reference::RegistryReference;
pub use runtime::{
    ARCHITECTURE, Demand, Isolation, OPERATING_SYSTEM, Resources, Runtime, RuntimeMode,
};
pub use secrets::{
    SecretBindings, SecretReference, restarts_on_change, validate_secret_bindings, validate_secrets,
};
pub use spec::{
    ChildBudget, InstanceSpec, Launch, NamedCreation, PullPolicy, RunSpec, process_defaults,
};
pub use valid::{Valid, Validate};

pub const MIB: u64 = 1024 * 1024;

// Bytes in `count` mebibytes, saturating at `u64::MAX`.
pub fn mib(count: u64) -> u64 {
    count.saturating_mul(MIB)
}

pub fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

pub(crate) fn one<T: From<u8>>() -> T {
    T::from(1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IdempotentRequest {
    pub request_id: RequestId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessIdentity {
    pub pid: u32,

    pub start_ticks: u64,
}
