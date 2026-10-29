//! Execution authority and conservative accounting, independent of guest headers.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::access::{Destination, Operation, Reference};
use crate::domain::{AttemptId, ClusterId, EgressGrantId, InstanceId, NodeId, RequestId};

mod inspection;
pub use inspection::{
    Allowance, Authorization, BrokerInspection, Inspection, OperationFilter, OperationPage,
};

/// Execution grant and conservative reservation contract.
pub const VERSION: u32 = 1;

/// Bounded raw broker credential delivery, independent of accounting metadata.
pub const CREDENTIAL_VERSION: u32 = 1;

/// Secret-delivery request over the protected host authority channel. The
/// controller derives the route and secret reference from the admitted operation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRequest {
    /// Explicit raw-delivery contract selected by the host adapter.
    pub version: u32,
    /// Host-selected attempt identity, never a guest bearer token.
    pub handle: Handle,
    /// Already admitted broker operation; no route or secret override is accepted.
    pub operation: RequestId,
}

/// Immutable configuration and current authority, without resolved credentials.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Snapshot {
    /// Current grant, deadlines, generation, and cumulative accounting.
    pub grant: Grant,
    /// Pinned exact-destination policy.
    pub policy: super::access::Policy,
    /// Pinned broker routes under the policy's fixed aliases.
    pub brokers: BTreeMap<String, super::access::BrokerRoute>,
}

/// Host gateway RPC. The adapter establishes scope independently of guest input.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Grant fixed by the attempt's trusted supervisor configuration.
    pub handle: Handle,
    /// One bounded accounting or authorization operation.
    pub action: Action,
}

/// Accounting actions carry neither payloads nor credential bytes.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    /// Check current authority without transferring policy metadata again.
    Check,
    /// Authorize and fetch the current pinned metadata.
    Snapshot,
    /// Admit an operation once; a replay returns retained dispatch evidence.
    Reserve {
        /// Host-generated operation identity.
        id: RequestId,
        /// Already parsed destination or broker route.
        target: Target,
    },
    /// Reserve up to a cumulative amount of nonrefundable byte credit.
    Credit {
        /// Admitted operation identity.
        id: RequestId,
        /// Total byte credit requested, including previously accepted credit.
        through_bytes: u64,
    },
    /// Record dispatch before sending an upstream application request or tunnel data.
    Dispatch {
        /// Admitted operation identity.
        id: RequestId,
    },
    /// Acknowledge handler termination, including after stop or revocation.
    Close {
        /// Admitted operation identity.
        id: RequestId,
        /// Observed result or explicit uncertainty.
        outcome: Outcome,
    },
    /// Fence a cancelled admission even when its original reply was lost.
    Cancel {
        /// Host-generated operation identity, fixed before sending admission.
        id: RequestId,
        /// Original target, preventing reuse with different routing input.
        target: Target,
    },
    /// Extend current grant authority without resetting allowances or operations.
    Renew {
        /// Stable renewal request identity.
        request_id: RequestId,
    },
}

/// Typed host RPC response. Secret delivery uses a separate bounded channel.
#[derive(Debug, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Reply {
    /// Authorized pinned configuration.
    Snapshot(Box<Snapshot>),
    /// Accepted operation evidence or cumulative credit.
    Reservation(Reservation),
    /// Present grant authority after renewal.
    Grant(Grant),
}

/// Controller time accompanies authority so workers need not share its wall clock.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Response {
    /// Unix milliseconds at the authorization boundary, before producing a reply.
    pub now_millis: i64,
    /// Current authority or accepted accounting evidence.
    pub reply: Reply,
}

/// Authenticated execution owner. Transport adapters must establish this scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    /// Cluster trust domain; absent for a standalone local worker.
    pub cluster: Option<ClusterId>,
    /// Actual executing node, including the standalone worker's persistent ID.
    pub node: NodeId,
    /// Retained instance identity.
    pub instance: InstanceId,
    /// Current application attempt.
    pub attempt: AttemptId,
}

/// Trusted-controller grant request. Never construct its scope from guest headers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Issue {
    /// Stable identity reused after a lost issuance response.
    pub request_id: RequestId,
    /// Owner established from current placement and authenticated node identity.
    pub scope: Scope,
}

/// Administrative revocation request; this never changes the workload's policy pin.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RevokeRequest {
    /// Stable identity reused after a lost reply.
    pub request_id: RequestId,
}

/// Gateway authority supplied only after authenticating its execution owner.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Handle {
    /// Attempt grant identity.
    pub grant: EgressGrantId,
    /// Scope established by the transport adapter, never guest request fields.
    pub scope: Scope,
    /// Current gateway-owner incarnation.
    pub generation: NonZeroU64,
}

/// Monotonic administrative authority. Expiry is also checked against the deadline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum State {
    /// May admit work while the deadline and current execution still authorize it.
    Active,
    /// Terminal revocation; renewing or issuing another grant cannot undo it.
    Revoked {
        /// Controller time at acceptance, in Unix milliseconds.
        at_millis: i64,
    },
}

/// Permanently charged allowances and cleanup-owned live operation count.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Usage {
    /// Accepted requests/tunnels, including cancelled and failed operations.
    pub requests: u64,
    /// Byte credit reserved before I/O, in both directions. Unused credit is spent.
    pub bytes: u64,
    /// Operations whose handlers have not acknowledged cleanup.
    pub active: u16,
}

/// Current authority for one attempt. Renewal never replaces usage counters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    /// Persistent grant identity; a retrying application receives a distinct grant.
    pub id: EgressGrantId,
    /// Independent controller journal authority, retained during reconstruction.
    pub authority: Uuid,
    /// Exact execution and trust-domain binding.
    pub scope: Scope,
    /// Immutable policy, including its broker revision selections.
    pub policy: Reference,
    /// Gateway-owner incarnation. Replacing an owner requires prior handler cleanup.
    pub generation: NonZeroU64,
    /// First acceptance time, in Unix milliseconds.
    pub issued_millis: i64,
    /// Latest observed controller time; backwards time denies new work.
    pub observed_millis: i64,
    /// Accepted deadline, bounded by the shortest selected capability lifetime.
    /// Unix milliseconds; outages cannot extend it.
    pub deadline_millis: i64,
    /// Administrative permission to continue renewing and admitting operations.
    pub state: State,
    /// Overall policy allowance, shared by proxy and broker requests.
    pub usage: Usage,
    /// Additional independent allowances for configured broker route names.
    pub brokers: BTreeMap<String, Usage>,
}

/// Guest-selected operation after strict parsing; contains no query or payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Target {
    /// Exact HTTP target or CONNECT authority.
    Proxy {
        /// Canonical destination checked against the immutable policy.
        destination: Destination,
        /// Forward HTTP request or opaque tunnel.
        operation: Operation,
    },
    /// Operator-configured route; the guest cannot nominate its origin or secret.
    Broker {
        /// Alias selected from the policy's immutable broker map.
        route: String,
        /// Exact allowed HTTP method.
        method: String,
        /// Exact origin-form path. Queries are excluded from retained accounting.
        path: String,
    },
}

/// Cleanup result; a dispatched operation can never be described as undispatched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// A complete upstream result was observed, including upstream rejection.
    Completed,
    /// Handler ended without marking any upstream dispatch.
    Cancelled,
    /// Dispatch was authorized but its complete result was not observed.
    Uncertain,
}

/// Durable dispatch evidence, deliberately separate from handler termination.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OperationState {
    /// Admission accepted; no upstream side effect is authorized yet.
    Admitted,
    /// Written before upstream I/O. Recovery must not replay the operation.
    Dispatched,
    /// Handler termination acknowledged; only concurrency capacity is released.
    Closed {
        /// Known result or explicit uncertainty, retained across restart.
        outcome: Outcome,
    },
}

/// One idempotently admitted operation and its nonrefundable byte credit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Reservation {
    /// Gateway-created operation identity; the guest never supplies this value.
    pub id: RequestId,
    /// Owning grant identity.
    pub grant: EgressGrantId,
    /// Owner generation which admitted this operation.
    pub generation: NonZeroU64,
    /// Authorized destination or fixed broker route.
    pub target: Target,
    /// Fixed absolute deadline. Renewing the grant never extends this operation.
    pub deadline_millis: i64,
    /// Effective idle deadline interval, bounded by policy and selected route.
    pub idle_seconds: u32,
    /// Cumulative byte credit; updating the same total is safe after reply loss.
    pub bytes: u64,
    /// Dispatch evidence and acknowledged handler cleanup.
    pub state: OperationState,
}
