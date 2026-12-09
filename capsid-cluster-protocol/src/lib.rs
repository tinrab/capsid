mod binding;
mod call;
mod client;
pub mod relay;
mod route;
pub mod sessions;

use std::{error::Error as StdError, net::SocketAddr, path::Path, time::Duration};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_identity::{Certificate, ControlTransport, Info};
use capsid_model::{
    ClusterId, NodeId, RequestId, TicketId,
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
};
use capsid_p2p::{LocalReply, LocalRequest, PeerId, Tunnel};
use capsid_placement::node::NodeAddress;
use serde::{Deserialize, Serialize};
use tokio::net::TcpStream;

pub use binding::{BindRequest, Binding, Check, ReplaceRequest};
pub use call::{AsNode, Call, IdentityQuery, NodeCall, call};
pub use client::{any_controller, attachment_connect, connect_tls, connect_worker, request_bytes};
pub use route::{Audience, Route, Traffic};

pub const BODY_LIMIT: usize = 32 * 1024;

pub const CONTROLLER_BODY_LIMIT: usize = 64 * 1024 * 1024;

pub const EGRESS_BODY_LIMIT: usize = 8192;

pub const EGRESS_RESPONSE_LIMIT: usize = 2 * 1024 * 1024;

pub const CHUNK_BYTES: usize = 1024 * 1024;

pub const EXECUTION_BODY_LIMIT: usize = 1024 * 1024;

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

pub const ATTACHMENT_PROTOCOL: &str = "capsid-worker-attachment-v1";

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub const LEADER_HEADER: &str = "x-capsid-leader";

// The `host` header of every request between nodes; TLS names the peer.
pub const CLUSTER_HOST: &str = "capsid-cluster";

// Enrollment tokens are 32 random bytes in lowercase hex.
pub const TOKEN_LENGTH: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("cluster HTTP")]
    Http(#[from] hyper::Error),

    #[error("cluster HTTP request")]
    Request(#[from] hyper::http::Error),

    #[error("cluster HTTP body")]
    Body(#[source] Box<dyn StdError + Send + Sync>),
}

impl From<HttpError> for Error {
    fn from(error: HttpError) -> Self {
        Self::internal("cluster transport").with_source(error)
    }
}

pub async fn connect(
    root: &Path,
    info: &Info,
    target: Endpoint,
    traffic: Traffic,
) -> Result<Attachment> {
    let protocol = match traffic {
        Traffic::Control => CONTROL_PROTOCOL,
        Traffic::Bulk => BULK_PROTOCOL,
    };
    let peer = info.libp2p.map(|_| root.peer());
    connect_destination(
        peer.as_deref(),
        control_destination(info, target)?,
        protocol,
    )
    .await
}

pub fn control_destination(info: &Info, target: Endpoint) -> Result<NodeAddress> {
    info.validate()?;
    match info.control_transport {
        ControlTransport::Tcp => Ok(NodeAddress::Tcp {
            endpoint: target.into(),
        }),
        ControlTransport::Libp2p => Ok(NodeAddress::Libp2p {
            peer: info
                .libp2p
                .ok_or_else(|| Error::internal("controller PeerId is missing"))?,
        }),
    }
}

pub async fn connect_destination(
    directory: Option<&Path>,
    destination: NodeAddress,
    protocol: &str,
) -> Result<Attachment> {
    destination.validate()?;
    let connect = async {
        match destination {
            NodeAddress::Tcp { endpoint } => {
                Ok(Box::new(TcpStream::connect(endpoint).await?) as Attachment)
            }
            NodeAddress::Libp2p { peer } => {
                let directory = directory.ok_or_else(|| {
                    Error::busy("selected libp2p transport has no local peer runtime")
                })?;
                open_peer(directory, peer, protocol).await
            }
        }
    };
    capsid_host::with_deadline(CONNECT_TIMEOUT, "destination connect", connect).await?
}

async fn open_peer(directory: &Path, peer: PeerId, protocol: &str) -> Result<Attachment> {
    let request = LocalRequest::Open {
        peer,
        protocol: protocol.into(),
    };
    let mut stream = if protocol == CONTROL_PROTOCOL {
        capsid_p2p::connect_control(directory, &request).await
    } else {
        capsid_p2p::connect_local(directory, &request).await
    }?;
    match capsid_p2p::receive_local(&mut stream).await? {
        LocalReply::Opened => Ok(Box::new(Tunnel::new(stream))),
        LocalReply::Error { message, .. } => Err(Error::internal(format!(
            "selected libp2p transport: {message}"
        ))),
        _ => Err(Error::internal(
            "selected libp2p transport answered an open with another reply",
        )),
    }
}

// Workers and proxies hold node credentials; controllers sign them.
pub fn node_role(role: Role) -> Result<Role> {
    if role == Role::Controller {
        return Err(Error::invalid(
            "controllers do not use node credential flows",
        ));
    }
    Ok(role)
}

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
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TokenRequest {
    pub role: Role,

    pub ttl_seconds: u32,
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

#[derive(Serialize, Deserialize)]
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
