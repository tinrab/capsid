mod binding;
mod call;
mod client;
mod connection;
mod late_renewal;
mod link;
mod messages;
pub mod relay;
mod route;
pub mod sessions;
mod worker_protocol;

use std::time::Duration;

use capsid_core::units::{KIB, MIB, bytes_usize};

pub use binding::{BindRequest, Binding, Check, ReplaceRequest};
pub use call::{AsNode, Call, IdentityQuery, NodeCall, call};
pub use client::{connect_tls, connect_worker};
pub use connection::{
    Controller, HttpError, connect, connect_destination, control_destination, node_role,
};
pub use late_renewal::LateRenewal;
pub use link::{HTTP2, Link};
pub use messages::{
    Claim, Enrollment, Grant, HostEnrollment, InitRequest, RecoveryCertificate, RecoveryRequest,
    RelayConnectivity, Renewal, TokenRequest,
};
pub use route::{Audience, Route, Traffic};
pub use worker_protocol::WorkerProtocol;

pub const MAX_CONTROLLER_BODY_BYTES: u64 = 64 * MIB;

pub const MAX_EGRESS_BODY_BYTES: u64 = 128 * KIB;

pub const CHUNK_BYTES: usize = bytes_usize(MIB);

// The commands or the observations of a worker that travel together.
pub const MAX_EXECUTION_BODY_BYTES: u64 = 16 * MIB;

pub const CONTROL_PROTOCOL: &str = "capsid-control-v1";

pub const BULK_PROTOCOL: &str = "capsid-bulk-v1";

pub const DATA_PROTOCOL: &str = "capsid-data-v1";

pub const ATTACHMENT_PROTOCOL: &str = "capsid-worker-attachment-v1";

// A connection to the leader that carries one request to the API, which an
// edge opens for a client or a sandbox's worker for the sandbox.
pub const API_PROTOCOL: &str = "capsid-api-v1";

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// How long the leader holds a poll that it has nothing to answer with.
pub const POLL_HOLD_TIMEOUT: Duration = Duration::from_secs(5);

pub const LEADER_HEADER: &str = "x-capsid-leader";

// The `host` header of every request between nodes; TLS names the peer.
pub const CLUSTER_HOST: &str = "capsid-cluster";

// Enrollment tokens are 32 random bytes in lowercase hex.
pub const TOKEN_LENGTH: usize = 64;
