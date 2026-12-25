use std::{error::Error as StdError, fmt, io, path::Path, time::Duration};

use capsid_client::Attachment;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, net, present};
use capsid_identity::{ControlTransport, Info, LOCAL_CONTROLLER};
use capsid_model::cluster::{Endpoint, Role};
use capsid_p2p::{LocalReply, LocalRequest, PeerId, Tunnel};
use capsid_placement::node::NodeAddress;
use hyper::http;
use rustls::pki_types::ServerName;
use tokio::net::{TcpStream, UnixStream};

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
        // A connection that broke comes back; a malformed message does not.
        let passing = match &error {
            HttpError::Http(error) => !error.is_parse() && !error.is_user(),
            HttpError::Request(_) => false,
            HttpError::Body(error) => error.is::<hyper::Error>(),
        };
        if passing {
            Self::busy("the connection to the controller broke").with_source(error)
        } else {
            Self::internal("cluster transport").with_source(error)
        }
    }
}

fn unreachable(error: io::Error) -> Error {
    Error::busy("the destination can't be reached").with_source(error)
}

// A controller a node can reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Controller {
    // The one that serves the node's own state directory.
    Local,

    Remote(Endpoint),
}

impl fmt::Display for Controller {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local => formatter.write_str("on this host"),
            Self::Remote(endpoint) => write!(formatter, "at {endpoint}"),
        }
    }
}

impl Controller {
    // The controllers a node knows, its own host's first.
    pub fn known(root: &StateRoot, info: &Info) -> Result<Vec<Self>> {
        let mut known = Vec::new();
        if present(&root.cluster().socket())? {
            known.push(Self::Local);
        }

        known.extend(info.controllers.iter().copied().map(Self::Remote));
        Ok(known)
    }

    pub(crate) fn server_name(self) -> Result<ServerName<'static>> {
        Ok(match self {
            Self::Local => {
                ServerName::try_from(LOCAL_CONTROLLER).map_err(capsid_identity::Error::from)?
            }
            Self::Remote(endpoint) => ServerName::IpAddress(endpoint.address().ip().into()),
        })
    }
}

pub async fn connect(
    root: &StateRoot,
    info: &Info,
    target: Controller,
    traffic: Traffic,
) -> Result<Attachment> {
    let target = match target {
        Controller::Remote(endpoint) => endpoint,
        Controller::Local => {
            let socket = UnixStream::connect(root.cluster().socket());
            let stream =
                capsid_host::with_deadline(CONNECT_TIMEOUT, "local controller connect", socket)
                    .await?
                    .map_err(unreachable)?;
            return Ok(Box::new(stream));
        }
    };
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
                let stream = TcpStream::connect(endpoint).await.map_err(unreachable)?;
                net::configure_socket(&stream)?;
                Ok(Box::new(stream) as Attachment)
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
        _ => Err(Error::unexpected_reply("the selected libp2p transport")),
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
