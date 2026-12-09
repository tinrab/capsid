use std::{
    os::fd::{AsFd, OwnedFd},
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_attachment::{
    Operation, Ticket,
    direct::{Action, DirectGrant, DirectRequest, GRANT_TTL, Reply},
};
use capsid_client::Stream;
use capsid_cluster_protocol::Route;
use capsid_error::{Error, Result};
use capsid_host::net::{self, read_frame};
use capsid_identity::{PeerDigest, grant_live};
use capsid_membership::load_membership;
use capsid_model::{
    cluster::{Role, WorkerSession},
    time::UnixMillis,
};
use tokio::sync::watch;

use crate::{attachments::worker::answer, enrolled::ManagementHandle};

const TICKET_TIMEOUT: Duration = Duration::from_secs(3);

const CLAIM_TIMEOUT: Duration = Duration::from_secs(35);

const CLAIM_INTERVAL: Duration = Duration::from_millis(100);

const CHECK_INTERVAL: Duration = Duration::from_secs(1);

fn session_changed() -> Error {
    Error::busy("worker attachment session changed")
}

#[derive(Clone)]
pub struct Context {
    pub current: watch::Receiver<Option<WorkerSession>>,
    pub management: ManagementHandle,
}

async fn control(root: &Path, request: &DirectRequest) -> Result<Reply> {
    let member = load_membership(root, Role::Worker)?;
    capsid_cluster_protocol::request(
        root,
        &member.cluster,
        Some(member.credentials()),
        Route::DirectAttachment,
        request,
    )
    .await
    .map_err(|error| Error::failure(error.category(), "attachment control").with_source(error))
}

struct Admitted {
    session: WorkerSession,
    ticket: Ticket,
    fingerprint: PeerDigest,
}

// Checks the caller's grant certificate against this worker and reads the
// ticket it signs.
async fn admit<T: Stream>(
    root: &Path,
    stream: &mut tokio_rustls::server::TlsStream<T>,
    context: &mut Context,
    origin: Option<&capsid_membership::p2p::Origin>,
) -> Result<Admitted> {
    let session = (*context.current.borrow_and_update())
        .ok_or_else(|| Error::busy("worker attachment session is not connected"))?;
    let member = load_membership(root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .ok_or_else(|| Error::denied("attachment client certificate required"))?;
    let (grant, expires) = DirectGrant::read_from(origin, certificate.as_ref())?;
    let fingerprint = PeerDigest::of(certificate.as_ref());
    if grant.cluster != member.cluster.id
        || grant.node != member.certificate.member.node
        || grant.node != session.node
        || !grant_live(expires, UnixMillis::now(), GRANT_TTL)
    {
        return Err(Error::denied(
            "attachment certificate differs from this worker or its admission lifetime",
        ));
    }

    let ticket: Ticket =
        capsid_host::with_deadline(TICKET_TIMEOUT, "attachment ticket", read_frame(stream))
            .await?
            .map_err(|error| {
                let error = Error::from(error);
                Error::failure(error.category(), "reading attachment ticket").with_source(error)
            })?;
    if grant != DirectGrant::create(member.cluster.id, &ticket, grant.proxy)? {
        return Err(Error::denied(
            "attachment payload differs from its signed operation",
        ));
    }
    Ok(Admitted {
        session,
        ticket,
        fingerprint,
    })
}

// Claims the ticket from the controller, retrying until it is ready.
async fn claim(root: &Path, request: &DirectRequest) -> Result<()> {
    let claiming = async {
        loop {
            if control(root, request).await?.ready {
                return Ok::<(), Error>(());
            }

            tokio::time::sleep(CLAIM_INTERVAL).await;
        }
    };
    capsid_host::with_deadline(CLAIM_TIMEOUT, "attachment claim", claiming).await?
}

async fn caller_left(socket: &impl AsFd) -> Result<()> {
    net::peer_closed(socket).await?;
    Err(Error::busy("attachment caller disconnected"))
}

pub async fn serve<T>(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<T>,
    mut context: Context,
    origin: Option<capsid_membership::p2p::Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let Admitted {
        session,
        ticket,
        fingerprint,
    } = admit(&root, &mut stream, &mut context, origin.as_ref()).await?;
    let socket: OwnedFd = stream.get_ref().0.as_fd().try_clone_to_owned()?;
    let mut request = DirectRequest {
        session,
        ticket: ticket.id,
        certificate_sha256: fingerprint,
        action: Action::Claim,
    };
    let accepted = tokio::select! {
        result = claim(&root, &request) => result,
        result = caller_left(&socket) => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    if let Err(error) = accepted {
        request.action = Action::Close;
        let _ = control(&root, &request).await;
        return Err(error);
    }

    request.action = Action::Check;
    let disconnect_on_fin = !matches!(&ticket.operation, Operation::Tcp { .. });
    let work = async {
        answer(&root, session, ticket, stream, context.management)
            .await
            .map_err(|error| {
                Error::failure(error.category(), "serving attachment").with_source(error)
            })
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
        result = caller_left(&socket), if disconnect_on_fin => result,
        _ = context.current.changed() => Err(session_changed()),
    };
    request.action = Action::Close;
    let _ = control(&root, &request).await;
    result
}
