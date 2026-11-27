use std::{num::NonZeroU16, time::Duration};

use cell_model::{InstanceId, NodeId, api::CopyRequest};
use tokio::io::AsyncReadExt as _;

use super::Delegation;
use crate::{
    attachment::Operation,
    cluster::{connect_destination, peers::DATA_PROTOCOL},
    error::{Error, Result},
    host,
    net::{Attachment, read_frame, write_frame},
    node::NodeAddress,
};

const RECEIPT_ACK_TIMEOUT: Duration = Duration::from_secs(2);

// The CLI has no peer runtime of its own, so a caller outside the daemon
// reaches libp2p destinations through the local daemon.
pub(crate) trait PeerDialer {
    async fn peer_data(&self, proxy: NodeId, peer: cell_p2p::PeerId) -> Result<Attachment>;
}

pub(crate) enum Copy {
    Stream(Attachment),
    Complete(cell_protocol::copy::Receipt),
}

fn incompatible(what: &str) -> Error {
    Error::internal(format!(
        "{what} response delegated an incompatible operation"
    ))
}

pub(crate) async fn control(dialer: &impl PeerDialer, bytes: &[u8]) -> Result<Vec<u8>> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(
        delegation.ticket.operation,
        Operation::Control { .. } | Operation::Logs { .. }
    ) {
        return Err(incompatible("control"));
    }

    let mut stream = connect(dialer, &delegation).await?;
    let result: cell_protocol::GuestResult = read_frame(&mut stream).await?;
    result.validate()?;
    Ok(serde_json::to_vec(&result)?)
}

pub(crate) async fn attach(dialer: &impl PeerDialer, bytes: &[u8]) -> Result<Attachment> {
    use cell_protocol::session::{Event, Rejection};

    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(delegation.ticket.operation, Operation::Attach { .. }) {
        return Err(incompatible("terminal"));
    }

    let mut stream = connect(dialer, &delegation).await?;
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
    dialer: &impl PeerDialer,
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
    Ok(Box::new(connect(dialer, &delegation).await?))
}

pub(crate) async fn copy(
    dialer: &impl PeerDialer,
    bytes: &[u8],
    expected: &CopyRequest,
) -> Result<Copy> {
    use cell_protocol::copy::{Ack, Response};

    let delegation: Delegation = serde_json::from_slice(bytes)?;
    let (request_id, action) = match &delegation.ticket.operation {
        Operation::Copy { request_id, action } | Operation::ManagedCopy { request_id, action } => {
            (request_id, action)
        }
        _ => return Err(incompatible("copy")),
    };
    if *request_id != expected.request_id
        || serde_json::to_vec(action)? != serde_json::to_vec(&expected.action)?
    {
        return Err(Error::denied(
            "delegated copy differs from its requested action or identity",
        ));
    }

    let mut stream = connect(dialer, &delegation).await?;
    match read_frame(&mut stream).await? {
        Response::Ready => Ok(Copy::Stream(Box::new(stream))),
        Response::Complete { receipt } => {
            if receipt.request_id != expected.request_id {
                return Err(Error::conflict("remote copy receipt identity mismatch"));
            }

            write_frame(
                &mut stream,
                &Ack {
                    request_id: receipt.request_id,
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
    dialer: &impl PeerDialer,
    delegation: &Delegation,
) -> Result<tokio_rustls::client::TlsStream<Attachment>> {
    delegation.validate()?;
    let socket = match delegation.destination {
        NodeAddress::Libp2p { peer } => dialer.peer_data(delegation.proxy, peer).await?,
        destination => connect_destination(None, destination, DATA_PROTOCOL).await?,
    };
    super::connect(delegation, socket).await
}
