use std::{
    os::fd::{AsFd, OwnedFd},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use tokio::sync::watch;
use cell_model::cluster::WorkerSession;

use super::{Action, DirectGrant, DirectRequest, Reply, Ticket};
use crate::{
    cluster::{
        self, PeerDigest,
        membership::load_membership,
        transport::{self, Route},
    },
    error::{Error, Result},
    host,
    net::{Stream, read_frame},
    worker::ManagementHandle,
};

const DISCONNECT_INTERVAL: Duration = Duration::from_millis(20);

const TICKET_TIMEOUT: Duration = Duration::from_secs(3);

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
}

async fn control(root: &Path, request: &DirectRequest) -> Result<Reply> {
    let member = load_membership(root)?;
    transport::request(
        &member.cluster,
        Some(member.credentials()),
        Route::DirectAttachment,
        request,
    )
    .await
    .map_err(|error| error.context("attachment control"))
}

async fn disconnected(descriptor: Arc<OwnedFd>) -> Result<()> {
    loop {
        let mut poll = [rustix::event::PollFd::new(
            descriptor.as_ref(),
            rustix::event::PollFlags::RDHUP,
        )];
        rustix::event::poll(
            &mut poll,
            Some(&rustix::event::Timespec {
                tv_sec: 0,
                tv_nsec: 0,
            }),
        )?;
        if poll[0].revents().intersects(
            rustix::event::PollFlags::RDHUP
                | rustix::event::PollFlags::HUP
                | rustix::event::PollFlags::ERR,
        ) {
            return Ok(());
        }

        tokio::time::sleep(DISCONNECT_INTERVAL).await;
    }
}

pub(crate) async fn serve<T>(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<T>,
    mut context: Context,
    origin: Option<cluster::p2p::Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let selected = (*context.current.borrow_and_update())
        .ok_or_else(|| Error::busy("worker attachment session is not connected"))?;
    let member = load_membership(&root)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .ok_or_else(|| Error::denied("attachment client certificate required"))?;
    let (grant, expires) = match &origin {
        Some(origin) => origin.attachment(certificate.as_ref())?,
        None => DirectGrant::parse(certificate.as_ref())?,
    };
    let fingerprint = PeerDigest::of(certificate.as_ref());
    if grant.cluster != member.cluster.id
        || grant.node != member.certificate.member.node
        || grant.node != selected.node
        || expires <= cluster::now()?
        || expires > cluster::now()? + super::CERT_TTL + 30
    {
        return Err(Error::denied(
            "attachment certificate differs from this worker or its admission lifetime",
        ));
    }

    let descriptor = Arc::new(stream.get_ref().0.as_fd().try_clone_to_owned()?);
    let ticket: Ticket =
        host::with_deadline(TICKET_TIMEOUT, "attachment ticket", read_frame(&mut stream))
            .await?
            .map_err(|error| Error::from(error).context("reading attachment ticket"))?;
    if grant != DirectGrant::create(member.cluster.id, &ticket, grant.proxy)? {
        return Err(Error::denied(
            "attachment payload differs from its signed operation",
        ));
    }

    let mut request = DirectRequest {
        session: selected,
        ticket: ticket.id,
        certificate_sha256: fingerprint,
        action: Action::Claim,
    };
    let claim = async {
        loop {
            if control(&root, &request).await?.ready {
                return Ok::<(), Error>(());
            }

            tokio::time::sleep(CLAIM_INTERVAL).await;
        }
    };
    let claim = async { host::with_deadline(CLAIM_TIMEOUT, "attachment claim", claim).await? };
    let caller_left = async {
        disconnected(Arc::clone(&descriptor)).await?;
        Err(Error::busy("attachment caller disconnected"))
    };
    let accepted = tokio::select! {
        result = claim => result,
        result = caller_left => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    if let Err(error) = accepted {
        request.action = Action::Close;
        let _ = control(&root, &request).await;
        return Err(error);
    }

    request.action = Action::Check;
    let disconnect_on_fin = !matches!(
        &ticket.operation,
        cluster::attachments::Operation::Tcp { .. }
    );
    let work = async {
        cluster::attachments::worker::answer(&root, selected, ticket, stream, context.management)
            .await
            .map_err(|error| error.context("serving attachment"))
    };
    let monitor = async {
        loop {
            tokio::time::sleep(CHECK_INTERVAL).await;
            control(&root, &request).await?;
        }
    };
    let result = tokio::select! {
        result = work => result,
        result = monitor => result,
        // TCP FIN closes only the caller's write half. The TCP codec must
        // continue returning data until the guest also closes its write half.
        result = disconnected(descriptor), if disconnect_on_fin => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    request.action = Action::Close;
    let _ = control(&root, &request).await;
    result
}
