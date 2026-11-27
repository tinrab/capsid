mod egress;
mod error;
mod ids;
mod instance;
pub mod ledger;
mod mounts;
mod name;
mod operation;
mod ports;
pub mod private_network;
pub mod restart;
mod runtime;
mod secrets;
mod spec;
#[cfg(test)]
mod testing;
pub mod time;

pub use egress::{EgressPolicy, PolicyReference};
pub use error::{Category, Error, Result};
pub use ids::*;
pub use instance::{
    Attempt, Completion, DesiredState, Instance, ObservedState, PendingReason, StartupStage,
    accepts_observation,
};
pub use mounts::{VolumeMount, VolumeMountRequest, WorkspaceMount, WorkspaceMountRequest};
pub use name::*;
pub use operation::{Operation, OperationKind, OperationSource, OperationState};
pub use ports::PublishedPort;
pub use runtime::{
    Isolation, MAX_MEMORY_MIB, MAX_VCPUS, MAX_WRITABLE_MIB, MIN_MEMORY_MIB, MIN_WRITABLE_MIB,
    Resources, Runtime,
};
pub use secrets::{SecretBindings, SecretReference, validate_secret_bindings};
use serde::{Deserialize, Serialize};
pub use spec::{
    ChildBudget, InstanceSpec, Launch, MAX_ARG_BYTES, MAX_ARGS, MAX_ENVIRONMENT,
    MAX_ENVIRONMENT_NAME_BYTES, MAX_ENVIRONMENT_VALUE_BYTES, NamedCreation, PullPolicy, RunSpec,
    Source, validate_process_input,
};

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
