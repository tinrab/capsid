use std::{
    os::fd::{AsFd, OwnedFd},
    time::Duration,
};

use capsid_attachment::{
    Operation, Ticket,
    direct::{Action, DirectAttachment, DirectRequest, Reply},
};
use capsid_client::Stream;
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    net::{self, read_frame},
};
use capsid_identity::Voucher;
use capsid_membership::{MemberLink, load_membership, p2p};
use capsid_model::cluster::{Role, WorkerSession};
use tokio::{sync::watch, time};
use tokio_rustls::server;

use crate::{
    attachments::worker::{Handles, answer},
    enrolled::ManagementHandle,
    vouchers,
};

const VOUCHER_TIMEOUT: Duration = Duration::from_secs(3);

const CLAIM_TIMEOUT: Duration = Duration::from_secs(35);

const CLAIM_INTERVAL: Duration = Duration::from_millis(100);

const CHECK_INTERVAL: Duration = Duration::from_secs(1);

fn session_changed() -> Error {
    Error::busy("worker attachment session changed")
}

#[derive(Clone)]
pub(crate) struct Context {
    pub current: watch::Receiver<Option<WorkerSession>>,

    pub management: ManagementHandle,

    pub link: MemberLink,

    pub handles: Handles,
}

async fn control(link: &MemberLink, request: &DirectRequest) -> Result<Reply> {
    link.call(request)
        .await
        .map_err(|error| Error::failure(error.category(), "attachment control").with_source(error))
}

// Reads the caller's voucher, and takes the ticket in it if it is for this worker.
async fn admit<T: Stream>(
    root: &StateRoot,
    stream: &mut server::TlsStream<T>,
    context: &mut Context,
    origin: Option<&p2p::Origin>,
) -> Result<(WorkerSession, Ticket)> {
    let session = (*context.current.borrow_and_update())
        .ok_or_else(|| Error::busy("worker attachment session is not connected"))?;
    let member = load_membership(root, Role::Worker)?;
    let voucher: Voucher =
        capsid_host::with_deadline(VOUCHER_TIMEOUT, "attachment voucher", read_frame(stream))
            .await?
            .map_err(|error| {
                let error = Error::from(error);
                Error::failure(error.category(), "reading attachment voucher").with_source(error)
            })?;
    let DirectAttachment { proxy, ticket } = vouchers::open(root, &member.cluster, &voucher, None)?;
    if let Some(origin) = origin {
        origin.proxy(Some(proxy))?;
    }

    let node = ticket.target.node();
    if node != member.node() || node != session.node {
        return Err(Error::denied("the voucher is for another worker"));
    }
    Ok((session, ticket))
}

// Claims the ticket from the controller, retrying until it is ready.
async fn claim(link: &MemberLink, request: &DirectRequest) -> Result<()> {
    capsid_host::poll_until_async(CLAIM_TIMEOUT, CLAIM_INTERVAL, || async {
        Ok::<_, Error>(control(link, request).await?.ready.then_some(()))
    })
    .await?
    .ok_or_else(|| Error::timed_out("attachment claim timed out"))
}

async fn caller_left(socket: &impl AsFd) -> Result<()> {
    net::peer_closed(socket).await?;
    Err(Error::busy("attachment caller disconnected"))
}

pub(crate) async fn serve<T>(
    root: StateRoot,
    mut stream: server::TlsStream<T>,
    mut context: Context,
    origin: Option<p2p::Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let (session, ticket) = admit(&root, &mut stream, &mut context, origin.as_ref()).await?;
    let socket: OwnedFd = stream.get_ref().0.as_fd().try_clone_to_owned()?;
    let mut request = DirectRequest {
        session,
        ticket: ticket.id,
        action: Action::Claim,
    };
    let accepted = tokio::select! {
        result = claim(&context.link, &request) => result,
        result = caller_left(&socket) => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    if let Err(error) = accepted {
        request.action = Action::Close;
        let _ = control(&context.link, &request).await;
        return Err(error);
    }

    request.action = Action::Check;
    let disconnect_on_fin = !matches!(&ticket.operation, Operation::Tcp { .. });
    let work = async {
        answer(
            &root,
            session,
            ticket,
            stream,
            context.management,
            &context.handles,
        )
        .await
        .map_err(|error| Error::failure(error.category(), "serving attachment").with_source(error))
    };
    let monitor = async {
        loop {
            time::sleep(CHECK_INTERVAL).await;
            control(&context.link, &request).await?;
        }
    };
    let result = tokio::select! {
        result = work => result,
        result = monitor => result,
        // TCP FIN closes only the caller's write half. The TCP codec must
        // continue returning data until the guest also closes its write half.
        result = caller_left(&socket), if disconnect_on_fin => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    request.action = Action::Close;
    let _ = control(&context.link, &request).await;
    result
}
