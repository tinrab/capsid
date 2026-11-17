use std::{num::NonZeroU16, time::Duration};

use cell_model::{InstanceId, NodeId};
use http_body_util::Full;
use hyper::{Method, Request, StatusCode, body::Bytes, header::HOST};
use tokio::io::AsyncReadExt as _;

use super::{Attachment, Client, PEER_DATA_UPGRADE, exchange};
use crate::{
    cluster::{
        attachments::{
            Operation,
            direct::{self, Delegation},
        },
        connect_destination,
        peers::DATA_PROTOCOL,
    },
    error::{Error, Result},
    host,
    net::{read_frame, write_frame},
    node::NodeAddress,
};

const PEER_DATA_TIMEOUT: Duration = Duration::from_secs(5);
const RECEIPT_ACK_TIMEOUT: Duration = Duration::from_secs(2);

fn incompatible(what: &str) -> Error {
    Error::internal(format!(
        "{what} response delegated an incompatible operation"
    ))
}

pub(crate) async fn control(client: &Client, bytes: &[u8]) -> Result<Vec<u8>> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(
        delegation.ticket.operation,
        Operation::Control { .. } | Operation::Logs { .. }
    ) {
        return Err(incompatible("control"));
    }

    let mut stream = connect(client, &delegation).await?;
    let result: cell_protocol::GuestResult = read_frame(&mut stream).await?;
    result.validate()?;
    Ok(serde_json::to_vec(&result)?)
}

pub(crate) async fn attach(client: &Client, bytes: &[u8]) -> Result<Attachment> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(delegation.ticket.operation, Operation::Attach { .. }) {
        return Err(incompatible("terminal"));
    }

    let mut stream = connect(client, &delegation).await?;
    use cell_protocol::session::{Event, Rejection};
    match read_frame(&mut stream).await? {
        Event::Attached => Ok(Box::new(stream)),
        Event::Rejected {
            reason: Rejection::Busy,
        } => Err(Error::conflict("command already attached")),
        Event::Rejected {
            reason: Rejection::Unknown,
        } => Err(Error::not_found(
            "unknown command or attempt; command was not executed",
        )),
        Event::Rejected {
            reason: Rejection::OffsetAhead,
        } => Err(Error::invalid("output offset is ahead of the command")),
        Event::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::internal("unexpected terminal attachment handshake")),
    }
}

pub(crate) async fn tcp(
    client: &Client,
    bytes: &[u8],
    instance: InstanceId,
    port: NonZeroU16,
) -> Result<Attachment> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if delegation.ticket.target.instance != instance
        || !matches!(delegation.ticket.operation, Operation::Tcp { port: granted } if granted == port)
    {
        return Err(Error::denied(
            "TCP delegation differs from the selected instance or port",
        ));
    }
    Ok(Box::new(connect(client, &delegation).await?))
}

pub(crate) enum Copy {
    Stream(Attachment),
    Complete(cell_protocol::copy::Receipt),
}

pub(crate) async fn copy(
    client: &Client,
    bytes: &[u8],
    expected: &crate::api::CopyRequest,
) -> Result<Copy> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    let (request_id, action) = match &delegation.ticket.operation {
        Operation::Copy { request_id, action } | Operation::ManagedCopy { request_id, action } => {
            (request_id, action)
        }
        _ => return Err(incompatible("copy")),
    };
    if *request_id != expected.request_id.to_string()
        || serde_json::to_vec(action)? != serde_json::to_vec(&expected.action)?
    {
        return Err(Error::denied(
            "delegated copy differs from its requested action or identity",
        ));
    }

    let mut stream = connect(client, &delegation).await?;
    use cell_protocol::copy::{Ack, Response};
    match read_frame(&mut stream).await? {
        Response::Ready => Ok(Copy::Stream(Box::new(stream))),
        Response::Complete { receipt } => {
            if receipt.request_id != expected.request_id.to_string() {
                return Err(Error::conflict("remote copy receipt identity mismatch"));
            }

            write_frame(
                &mut stream,
                &Ack {
                    request_id: receipt.request_id.clone(),
                },
            )
            .await?;
            let mut trailing = [0; 1];
            if host::with_deadline(
                RECEIPT_ACK_TIMEOUT,
                "remote copy receipt acknowledgement",
                stream.read(&mut trailing),
            )
            .await??
                != 0
            {
                return Err(Error::internal(
                    "unexpected bytes after remote copy receipt",
                ));
            }
            Ok(Copy::Complete(receipt))
        }
        Response::Rejected { message } => Err(Error::internal(format!(
            "copy rejected before publication: {message}"
        ))),
        Response::Uncertain { message } => Err(Error::internal(format!(
            "copy outcome uncertain; original request will not replay: {message}"
        ))),
    }
}

async fn connect(
    client: &Client,
    delegation: &Delegation,
) -> Result<tokio_rustls::client::TlsStream<Attachment>> {
    delegation.validate()?;
    // The CLI has no peer runtime of its own; libp2p destinations go through the local daemon.
    let socket = match delegation.destination {
        NodeAddress::Libp2p { peer } => peer_data(client, delegation.proxy, peer).await?,
        destination => connect_destination(None, destination, DATA_PROTOCOL).await?,
    };
    direct::connect(delegation, socket).await
}

async fn peer_data(client: &Client, proxy: NodeId, peer: cell_p2p::PeerId) -> Result<Attachment> {
    let request = exchange::build(
        exchange::upgrade_request(
            Request::builder()
                .method(Method::GET)
                .uri(format!("/v1/peer-data/{proxy}/{peer}"))
                .header(HOST, "cell"),
            PEER_DATA_UPGRADE,
        ),
        Full::new(Bytes::new()),
    )?;
    host::with_deadline(PEER_DATA_TIMEOUT, "peer data connection", async {
        let reply = client.exchange(request).await?;
        if reply.status() != StatusCode::SWITCHING_PROTOCOLS {
            return Err(reply.rejection().await);
        }
        reply.upgraded(PEER_DATA_UPGRADE).await
    })
    .await?
}
