pub mod access;
pub mod activity;
pub mod api;
pub mod autoscale;
pub mod bundle;
pub mod checkpoint;
pub mod cluster;
pub mod drain;
mod egress;
mod error;
pub mod execution;
pub mod failure;
mod instance;
pub mod job;
pub mod ledger;
pub mod logs;
pub mod management;
mod mounts;
mod name;
mod operation;
pub mod pool;
mod ports;
pub mod private_network;
pub mod project;
pub mod publication;
mod reference;
pub mod relocation;
pub mod restart;
pub mod run;
mod runtime;
mod secrets;
mod spec;
pub mod template;
#[cfg(test)]
mod testing;
pub mod time;
mod valid;
pub mod versions;
pub mod volume;
pub mod worker;
pub mod workload;
pub mod workspace;

pub use cell_protocol::{
    AgentId, AgentTag, AttemptId, BackupId, CheckpointId, ClusterId, DiskStagingId, EgressGrantId,
    InstanceId, JobGroupId, JobRunId, LeaseId, LedgerId, NetworkId, NodeId, OperationId, PoolId,
    PreparationId, ProjectId, ReplicaId, RequestId, RevisionId, ServiceId, TemplateId, TransferId,
    VolumeId,
    WorkloadId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
};
pub use egress::{EgressPolicy, PolicyReference};
pub use error::{Category, Error, Result};
pub use instance::{
    Attempt, Completion, DesiredState, Instance, ObservedState, PendingReason, StartupStage,
    accepts_observation,
};
pub use mounts::{VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest};
pub use name::{
    IMAGE_ALIAS, MAX_IMAGE_ALIAS_LEN, MAX_NAME_LEN, MAX_SECRET_NAME_LEN, MAX_SELECTOR_LEN, NAME,
    Name, NameRule, SECRET_NAME, SELECTOR,
};
pub use operation::{Operation, OperationKind, OperationSource, OperationState};
pub use ports::PublishedPort;
pub use reference::RegistryReference;
pub use runtime::{
    ARCHITECTURE, Isolation, MAX_MEMORY_MIB, MAX_VCPUS, MAX_WRITABLE_MIB, MIN_MEMORY_MIB,
    MIN_WRITABLE_MIB, OPERATING_SYSTEM, Resources, Runtime, RuntimeMode,
};
pub use secrets::{SecretBindings, SecretReference, validate_secret_bindings};
use serde::{Deserialize, Serialize};
pub use spec::{
    ChildBudget, InstanceSpec, Launch, MAX_ARG_BYTES, MAX_ARGS, MAX_ENVIRONMENT,
    MAX_ENVIRONMENT_NAME_BYTES, MAX_ENVIRONMENT_VALUE_BYTES, NamedCreation, PullPolicy, RunSpec,
    Source, validate_process_input,
};
pub use valid::{Valid, Validate};

pub fn is_default<T: Default + PartialEq>(value: &T) -> bool {
    *value == T::default()
}

pub fn one<T: From<u8>>() -> T {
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
