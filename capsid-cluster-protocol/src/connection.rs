use std::{error::Error as StdError, path::Path, time::Duration};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::{ControlTransport, Info};
use capsid_model::cluster::{Endpoint, Role};
use capsid_p2p::{LocalReply, LocalRequest, PeerId, Tunnel};
use capsid_placement::node::NodeAddress;
use hyper::http;
use tokio::net::TcpStream;

use crate::{BULK_PROTOCOL, CONTROL_PROTOCOL, Traffic};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    #[error("cluster HTTP")]
    Http(#[from] hyper::Error),

    #[error("cluster HTTP request")]
    Request(#[from] http::Error),

    #[error("cluster HTTP body")]
    Body(#[source] Box<dyn StdError + Send + Sync>),
}

impl From<HttpError> for Error {
    fn from(error: HttpError) -> Self {
        Self::internal("cluster transport").with_source(error)
    }
}

pub async fn connect(
    root: &StateRoot,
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
