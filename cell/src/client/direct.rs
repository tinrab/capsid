//! Resolve an administrator-authorized attachment without relaying its payload there.

use super::Attachment;
use crate::cluster::attachments::{
    Operation,
    direct::{self, Delegation},
};
use std::io;

pub(super) async fn control(bytes: &[u8]) -> io::Result<Vec<u8>> {
    let delegation: Delegation = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    if !matches!(
        delegation.ticket.operation,
        Operation::Control { .. } | Operation::Logs { .. }
    ) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control response delegated an incompatible operation",
        ));
    }
    let mut stream = direct::connect(&delegation).await?;
    let result: cell_protocol::GuestResult = direct::read(&mut stream).await?;
    result.validate_output()?;
    serde_json::to_vec(&result).map_err(io::Error::other)
}

pub(super) async fn attach(bytes: &[u8]) -> io::Result<Attachment> {
    let delegation: Delegation = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    if !matches!(delegation.ticket.operation, Operation::Attach { .. }) {
        return Err(io::Error::other(
            "terminal response delegated an incompatible operation",
        ));
    }
    let mut stream = direct::connect(&delegation).await?;
    use cell_protocol::session::{Event, Rejection};
    match direct::read(&mut stream).await? {
        Event::Attached => Ok(Box::new(stream)),
        Event::Rejected {
            reason: Rejection::Busy,
        } => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "command already attached",
        )),
        Event::Rejected {
            reason: Rejection::Unknown,
        } => Err(io::Error::new(
            io::ErrorKind::NotFound,
            "unknown command or attempt; command was not executed",
        )),
        Event::Rejected {
            reason: Rejection::OffsetAhead,
        } => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output offset is ahead of the command",
        )),
        Event::Error { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other("unexpected terminal attachment handshake")),
    }
}

pub(super) async fn tcp(
    bytes: &[u8],
    instance: crate::domain::InstanceId,
    port: std::num::NonZeroU16,
) -> io::Result<Attachment> {
    let delegation: Delegation = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    if delegation.ticket.target.instance != instance
        || !matches!(delegation.ticket.operation, Operation::Tcp { port: granted } if granted == port)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "TCP delegation differs from the selected instance or port",
        ));
    }
    Ok(Box::new(direct::connect(&delegation).await?))
}

pub(super) enum Copy {
    Stream(Attachment),
    Complete(cell_protocol::copy::Receipt),
}
pub(super) async fn copy(bytes: &[u8], expected: &crate::api::CopyRequest) -> io::Result<Copy> {
    let delegation: Delegation = serde_json::from_slice(bytes).map_err(io::Error::other)?;
    let (request_id, action) = match &delegation.ticket.operation {
        Operation::Copy { request_id, action } | Operation::ManagedCopy { request_id, action } => {
            (request_id, action)
        }
        _ => {
            return Err(io::Error::other(
                "copy response delegated an incompatible operation",
            ));
        }
    };
    if *request_id != expected.request_id.to_string()
        || serde_json::to_vec(action).map_err(io::Error::other)?
            != serde_json::to_vec(&expected.action).map_err(io::Error::other)?
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "delegated copy differs from its requested action or identity",
        ));
    }
    let mut stream = direct::connect(&delegation).await?;
    use cell_protocol::copy::{Ack, Response};
    use tokio::io::AsyncReadExt;
    match direct::read(&mut stream).await? {
        Response::Ready => Ok(Copy::Stream(Box::new(stream))),
        Response::Complete { receipt } => {
            if receipt.request_id != expected.request_id.to_string() {
                return Err(io::Error::other("remote copy receipt identity mismatch"));
            }
            direct::write(
                &mut stream,
                &Ack {
                    request_id: receipt.request_id.clone(),
                },
            )
            .await?;
            let mut trailing = [0; 1];
            if tokio::time::timeout(
                std::time::Duration::from_secs(2),
                stream.read(&mut trailing),
            )
            .await
            .map_err(io::Error::other)??
                != 0
            {
                return Err(io::Error::other(
                    "unexpected bytes after remote copy receipt",
                ));
            }
            Ok(Copy::Complete(receipt))
        }
        Response::Rejected { message } => Err(io::Error::other(format!(
            "copy rejected before publication: {message}"
        ))),
        Response::Uncertain { message } => Err(io::Error::other(format!(
            "copy outcome uncertain; original request will not replay: {message}"
        ))),
    }
}
