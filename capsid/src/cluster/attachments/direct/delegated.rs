use std::{num::NonZeroU16, time::Duration};

use capsid_client::{Attachment, Client, Delegate, DelegatedCopy, Handoff};
use capsid_host::net::{read_frame, write_frame};
use capsid_model::{InstanceId, api::CopyRequest};
use capsid_store::node::NodeAddress;
use tokio::io::AsyncReadExt as _;

use super::Delegation;
use crate::attachment::Operation;
use capsid_cluster_protocol::{connect_destination, DATA_PROTOCOL};
use capsid_error::{Error, Result};

const RECEIPT_ACK_TIMEOUT: Duration = Duration::from_secs(2);

// Completes the operations the daemon hands to a peer worker by connecting
// to that worker directly with the delegated credentials.
pub struct Delegator;

impl Delegate for Delegator {
    fn control<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Vec<u8>> {
        Box::pin(async move { Ok(control(client, delegation).await?) })
    }

    fn attach<'a>(&'a self, client: &'a Client, delegation: &'a [u8]) -> Handoff<'a, Attachment> {
        Box::pin(async move { Ok(attach(client, delegation).await?) })
    }

    fn tcp<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        instance: InstanceId,
        port: NonZeroU16,
    ) -> Handoff<'a, Attachment> {
        Box::pin(async move { Ok(tcp(client, delegation, instance, port).await?) })
    }

    fn copy<'a>(
        &'a self,
        client: &'a Client,
        delegation: &'a [u8],
        request: &'a CopyRequest,
    ) -> Handoff<'a, DelegatedCopy> {
        Box::pin(async move { Ok(copy(client, delegation, request).await?) })
    }
}

fn incompatible(what: &str) -> Error {
    Error::internal(format!(
        "{what} response delegated an incompatible operation"
    ))
}

async fn control(client: &Client, bytes: &[u8]) -> Result<Vec<u8>> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(
        delegation.ticket.operation,
        Operation::Control { .. } | Operation::Logs { .. } | Operation::Result { .. }
    ) {
        return Err(incompatible("control"));
    }

    let mut stream = connect(client, &delegation).await?;
    let result: capsid_protocol::GuestResult = read_frame(&mut stream).await?;
    result.validate()?;
    Ok(serde_json::to_vec(&result)?)
}

async fn attach(client: &Client, bytes: &[u8]) -> Result<Attachment> {
    use capsid_protocol::session::{Event, Rejection};

    let delegation: Delegation = serde_json::from_slice(bytes)?;
    if !matches!(delegation.ticket.operation, Operation::Attach { .. }) {
        return Err(incompatible("terminal"));
    }

    let mut stream = connect(client, &delegation).await?;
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

async fn tcp(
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

async fn copy(client: &Client, bytes: &[u8], expected: &CopyRequest) -> Result<DelegatedCopy> {
    use capsid_protocol::copy::{Ack, Response};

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

    let mut stream = connect(client, &delegation).await?;
    match read_frame(&mut stream).await? {
        Response::Ready => Ok(DelegatedCopy::Stream(Box::new(stream))),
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
            if capsid_host::with_deadline(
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
            Ok(DelegatedCopy::Complete(receipt))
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
    let socket = match delegation.destination {
        NodeAddress::Libp2p { peer } => client.peer_data(delegation.proxy, peer).await?,
        destination => connect_destination(None, destination, DATA_PROTOCOL).await?,
    };
    super::connect(delegation, socket).await
}
