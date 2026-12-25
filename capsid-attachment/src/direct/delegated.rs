use std::{num::NonZeroU16, time::Duration};

use capsid_client::{Attachment, Client, Delegate, DelegatedCopy, Handoff};
use capsid_cluster_protocol::{DATA_PROTOCOL, connect_destination};
use capsid_error::{Error, Result};
use capsid_host::net::{read_frame, write_frame};
use capsid_model::{InstanceId, api::CopyRequest};
use capsid_placement::node::NodeAddress;
use capsid_protocol::{
    GuestResult,
    copy::{Ack, Response},
    session::{Event, Rejection},
};
use tokio::io::AsyncReadExt as _;
use tokio_rustls::client::TlsStream;

use crate::{
    Operation,
    direct::{self, Delegation, DirectAttachment},
};

const RECEIPT_ACK_TIMEOUT: Duration = Duration::from_secs(2);

// Completes the operations the daemon hands to a peer worker by connecting
// to that worker directly with the voucher it gave.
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
    let (delegation, attachment) = read(bytes)?;
    if !matches!(
        attachment.ticket.operation,
        Operation::Control { .. } | Operation::Logs { .. } | Operation::Result { .. }
    ) {
        return Err(incompatible("control"));
    }

    let mut stream = connect(client, &delegation, &attachment).await?;
    let result: GuestResult = read_frame(&mut stream).await?;
    result.validate()?;
    Ok(serde_json::to_vec(&result)?)
}

async fn attach(client: &Client, bytes: &[u8]) -> Result<Attachment> {
    let (delegation, attachment) = read(bytes)?;
    if !matches!(attachment.ticket.operation, Operation::Attach { .. }) {
        return Err(incompatible("terminal"));
    }

    let mut stream = connect(client, &delegation, &attachment).await?;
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
        _ => Err(Error::unexpected_reply("the worker")),
    }
}

async fn tcp(
    client: &Client,
    bytes: &[u8],
    instance: InstanceId,
    port: NonZeroU16,
) -> Result<Attachment> {
    let (delegation, attachment) = read(bytes)?;
    if attachment.ticket.target.attempt()?.instance != instance
        || !matches!(attachment.ticket.operation, Operation::Tcp { port: granted } if granted == port)
    {
        return Err(Error::denied(
            "TCP delegation differs from the selected instance or port",
        ));
    }
    Ok(Box::new(connect(client, &delegation, &attachment).await?))
}

async fn copy(client: &Client, bytes: &[u8], expected: &CopyRequest) -> Result<DelegatedCopy> {
    let (delegation, attachment) = read(bytes)?;
    let (Operation::Copy { request_id, action } | Operation::ManagedCopy { request_id, action }) =
        &attachment.ticket.operation
    else {
        return Err(incompatible("copy"));
    };
    if *request_id != expected.request_id || *action != expected.action {
        return Err(Error::denied(
            "delegated copy differs from its requested action or identity",
        ));
    }

    let mut stream = connect(client, &delegation, &attachment).await?;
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

fn read(bytes: &[u8]) -> Result<(Delegation, DirectAttachment)> {
    let delegation: Delegation = serde_json::from_slice(bytes)?;
    let attachment = delegation.open()?;
    Ok((delegation, attachment))
}

async fn connect(
    client: &Client,
    delegation: &Delegation,
    attachment: &DirectAttachment,
) -> Result<TlsStream<Attachment>> {
    let socket = match delegation.destination {
        NodeAddress::Libp2p { peer } => client.peer_data(attachment.proxy, peer).await?,
        destination @ NodeAddress::Tcp { .. } => {
            connect_destination(None, destination, DATA_PROTOCOL).await?
        }
    };
    direct::connect(delegation, &attachment.ticket, socket).await
}
