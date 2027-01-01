use std::net::SocketAddr;

use capsid_identity::{Certificate, ControlTransport, Info};
use capsid_model::{
    ClusterId, NodeId, RequestId, TicketId,
    cluster::{Endpoint, Marks, Role, WorkerSession},
    time::UnixMillis,
};
use serde::{Deserialize, Serialize};

// How a relay accepts the connections it carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RelayConnectivity {
    Tcp {
        listen: SocketAddr,

        advertise: SocketAddr,
    },

    Libp2p,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub cluster: Info,

    pub role: Role,

    pub expires_at: UnixMillis,

    pub token: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InitRequest {
    pub endpoint: Endpoint,

    #[serde(default)]
    pub libp2p: Option<capsid_p2p::Config>,

    #[serde(default)]
    pub control_transport: ControlTransport,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_listen: Option<SocketAddr>,

    // Forgets where this controller serves the network API.
    #[serde(default)]
    pub no_api: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    pub role: Role,

    pub ttl_ms: u64,

    // What the host that joins is marked with from its start.
    #[serde(default, skip_serializing_if = "Marks::is_empty")]
    pub marks: Marks,
}

impl TokenRequest {
    pub fn new(role: Role, ttl_ms: u64) -> Self {
        Self {
            role,
            ttl_ms,
            marks: Marks::default(),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Enrollment {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub role: Role,

    pub token: String,

    #[serde(with = "capsid_core::encoding")]
    pub csr: Vec<u8>,
}

// A controller asks for the worker certificate of its own host.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostEnrollment {
    #[serde(with = "capsid_core::encoding")]
    pub csr: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Renewal {
    pub request_id: RequestId,

    #[serde(with = "capsid_core::encoding")]
    pub csr: Vec<u8>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryRequest {
    pub cluster: ClusterId,

    pub node: NodeId,

    pub request_id: RequestId,

    #[serde(with = "capsid_core::encoding")]
    pub csr: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryCertificate {
    pub request: RecoveryRequest,

    pub certificate: Certificate,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Claim {
    pub session: WorkerSession,

    pub ticket: TicketId,
}
