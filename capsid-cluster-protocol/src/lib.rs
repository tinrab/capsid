mod binding;
mod call;
mod client;
mod connection;
mod link;
mod messages;
pub mod relay;
mod route;
pub mod sessions;

use std::time::Duration;

pub use binding::{BindRequest, Binding, Check, ReplaceRequest};
pub use call::{AsNode, Call, IdentityQuery, NodeCall, call};
pub use client::{any_controller, connect_tls, connect_worker, request_bytes, upgrade_connect};
pub use connection::{
    Controller, HttpError, connect, connect_destination, control_destination, node_role,
};
pub use link::{HTTP2, Link};
pub use messages::{
    Claim, Enrollment, Grant, HostEnrollment, InitRequest, RecoveryCertificate, RecoveryRequest,
    RelayConnectivity, Renewal, TokenRequest,
};
pub use route::{Audience, Route, Traffic};

pub const BODY_LIMIT: usize = 32 * 1024;

pub const CONTROLLER_BODY_LIMIT: usize = 64 * 1024 * 1024;

pub const EGRESS_BODY_LIMIT: usize = 8192;

pub const EGRESS_RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

pub const CHUNK_BYTES: usize = 1024 * 1024;

// The commands or the observations of a worker that travel together.
pub const EXECUTION_BODY_LIMIT: usize = 8 * 1024 * 1024;

// A loaded script version: its modules, escaped in JSON, with its vars and
// secrets.
pub const GUEST_RESPONSE_LIMIT: usize = 4 * 1024 * 1024;

// An upload step carries one extent of at most CHUNK_BYTES in base64.
pub const UPLOAD_BODY_LIMIT: usize = 2 * 1024 * 1024;

pub const CONTROL_PROTOCOL: &str = "capsid-control-v1";

pub const BULK_PROTOCOL: &str = "capsid-bulk-v1";

pub const DATA_PROTOCOL: &str = "capsid-data-v1";

pub const INGRESS_ALPN: &[u8] = b"capsid-service-ingress-v1";

pub const PRIVATE_SERVICE_ALPN: &[u8] = b"capsid-private-service-v1";

pub const EDGE_ALPN: &[u8] = b"capsid-edge-v1";

// A request that a script host sends to an object whose shard's owner runs on
// another worker.
pub const DURABLE_ALPN: &[u8] = b"capsid-durable-v1";

// A request from the worker of a shard's owner to another worker that keeps
// one of the shard's replicas: a commit, a claim, or a whole object.
pub const REPLICA_ALPN: &[u8] = b"capsid-replica-v1";

// Requests from the sequencer of a ledger to the other workers that keep its
// segment log, over one long-lived connection per peer.
pub const SEGMENT_ALPN: &[u8] = b"capsid-segment-v1";

// Calls to a ledger's sequencer from a worker whose sandboxes bind it.
pub const LEDGER_ALPN: &[u8] = b"capsid-ledger-v1";

// Reads of a checkpoint's files from the worker that holds it, by a worker
// that restores it, over one connection for the whole copy.
pub const CHECKPOINT_ALPN: &[u8] = b"capsid-checkpoint-v1";

// The steps on the blobs of buckets that a worker holds.
pub const BLOB_ALPN: &[u8] = b"capsid-blob-v1";

pub const ATTACHMENT_PROTOCOL: &str = "capsid-worker-attachment-v1";

// A connection to the leader that carries one request to the API, which an
// edge opens for a client or a sandbox's worker for the sandbox.
pub const API_PROTOCOL: &str = "capsid-api-v1";

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// How long the leader holds a poll that it has nothing to answer with.
pub const HOLD_TIMEOUT: Duration = Duration::from_secs(5);

pub const LEADER_HEADER: &str = "x-capsid-leader";

// The `host` header of every request between nodes; TLS names the peer.
pub const CLUSTER_HOST: &str = "capsid-cluster";

// Enrollment tokens are 32 random bytes in lowercase hex.
pub const TOKEN_LENGTH: usize = 64;
