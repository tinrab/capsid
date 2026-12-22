mod inspection;

use std::collections::BTreeMap;

use capsid_core::{
    named_enum,
    units::{KIB, bytes_usize},
};
use capsid_model::{
    AttemptId, AuthorityEpoch, ClusterId, EgressGrantId, InstanceId, NodeId, PolicyReference,
    RequestId, time::UnixMillis,
};
pub use inspection::{
    Allowance, Authorization, BrokerInspection, Inspection, OperationFilter, OperationPage,
};
use serde::{Deserialize, Serialize};

use crate::access::{BrokerRoute, Destination, Operation, Policy};

pub const MAX_CREDENTIAL_BYTES: usize = bytes_usize(4 * KIB);

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRequest {
    pub version: u32,

    pub handle: Handle,

    pub operation: RequestId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    pub grant: Grant,

    pub policy: Policy,

    pub brokers: BTreeMap<String, BrokerRoute>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub handle: Handle,

    pub action: Action,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    Check,

    Snapshot,

    Reserve { id: RequestId, target: Target },

    Credit { id: RequestId, through_bytes: u64 },

    Dispatch { id: RequestId },

    Close { id: RequestId, outcome: Outcome },

    Cancel { id: RequestId, target: Target },

    Renew { id: RequestId },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Reply {
    Snapshot(Box<Snapshot>),

    Reservation(Reservation),

    Grant(Grant),
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub answered_at: UnixMillis,

    pub reply: Reply,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub cluster: Option<ClusterId>,

    pub node: NodeId,

    pub instance: InstanceId,

    pub attempt: AttemptId,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issue {
    pub request_id: RequestId,

    pub scope: Scope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Handle {
    pub grant: EgressGrantId,

    pub scope: Scope,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    Active,

    Revoked { at: UnixMillis },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    pub requests: u64,

    pub bytes: u64,

    pub active: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub id: EgressGrantId,

    pub authority: AuthorityEpoch,

    pub scope: Scope,

    pub policy: PolicyReference,

    pub issued_at: UnixMillis,

    pub observed_at: UnixMillis,

    pub expires_at: UnixMillis,

    pub state: State,

    pub usage: Usage,

    pub brokers: BTreeMap<String, Usage>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    Proxy {
        destination: Destination,

        operation: Operation,
    },

    Broker {
        route: String,

        method: String,

        path: String,
    },
}

named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum Outcome {
        Completed = "completed",
        Cancelled = "cancelled",
        Uncertain = "uncertain",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationState {
    Admitted,

    Dispatched,

    Closed { outcome: Outcome },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    pub id: RequestId,

    pub grant: EgressGrantId,

    pub target: Target,

    pub expires_at: UnixMillis,

    pub idle_seconds: u32,

    pub bytes: u64,

    pub state: OperationState,
}
