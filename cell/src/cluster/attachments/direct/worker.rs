use super::{Action, Grant, Handshake, Reply, Request, Ticket, read, write};
use crate::cluster::{self, transport, worker::load_membership};
use axum::http::Method;
use std::{
    io,
    os::fd::{AsFd, OwnedFd},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::watch;

#[derive(Clone)]
pub(crate) struct Context {
    pub current: watch::Receiver<Option<cluster::sessions::Session>>,
    pub management: crate::worker::ManagementHandle,
}

async fn control(root: &Path, request: &Request) -> io::Result<Reply> {
    let member = load_membership(root)?;
    transport::request(
        &member.cluster,
        Some((&member.certificate.certificate, &member.key)),
        Method::POST,
        "/worker/v1/direct-attachment",
        request,
    )
    .await
    .map_err(|error| io::Error::new(error.kind(), format!("attachment control: {error}")))
}

async fn disconnected(descriptor: Arc<OwnedFd>) -> io::Result<()> {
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
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

pub(in crate::cluster) async fn serve<T>(
    root: PathBuf,
    mut stream: tokio_rustls::server::TlsStream<T>,
    mut context: Context,
    origin: Option<cluster::p2p::Origin>,
) -> io::Result<()>
where
    T: crate::client::Stream + AsFd + 'static,
{
    let selected = (*context.current.borrow_and_update()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::NotConnected,
            "worker attachment session is not connected",
        )
    })?;
    let member = load_membership(&root)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|c| c.first())
        .ok_or_else(|| io::Error::other("attachment client certificate required"))?;
    let (grant, expires) = match &origin {
        Some(origin) => origin.attachment(certificate.as_ref())?,
        None => Grant::parse(certificate.as_ref())?,
    };
    let fingerprint = cluster::digest(certificate.as_ref());
    if grant.cluster != member.cluster.id
        || grant.node != member.certificate.member.node
        || grant.node != selected.node
        || expires <= cluster::now()?
        || expires > cluster::now()? + super::CERT_TTL + 30
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment certificate differs from this worker or its admission lifetime",
        ));
    }
    let descriptor = Arc::new(stream.get_ref().0.as_fd().try_clone_to_owned()?);
    let ticket: Ticket = tokio::time::timeout(Duration::from_secs(3), read(&mut stream))
        .await
        .map_err(io::Error::other)?
        .map_err(|error| {
            io::Error::new(error.kind(), format!("reading attachment ticket: {error}"))
        })?;
    if grant != Grant::new(member.cluster.id, &ticket, grant.proxy)? {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "attachment payload differs from its signed operation",
        ));
    }
    let mut request = Request {
        session: selected,
        ticket: ticket.id,
        certificate_sha256: fingerprint,
        action: Action::Claim,
    };
    let claim = async {
        loop {
            if control(&root, &request).await?.ready {
                return Ok::<(), io::Error>(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let accepted = tokio::select! {
        result=tokio::time::timeout(Duration::from_secs(35),claim)=>result.map_err(io::Error::other)?,
        result=disconnected(Arc::clone(&descriptor))=>result.and_then(|()|Err(io::ErrorKind::ConnectionAborted.into())),
        _=context.current.changed()=>Err(io::Error::new(io::ErrorKind::ConnectionAborted,"worker attachment session changed")),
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
        let directory = root.clone();
        let prepared = tokio::task::spawn_blocking(move || {
            super::super::worker::prepare(&directory, selected, &ticket)
        })
        .await
        .map_err(io::Error::other)?;
        let failure = prepared
            .as_ref()
            .err()
            .map(|e| cluster::attachments::Failure {
                busy: e.kind() == io::ErrorKind::AlreadyExists,
                message: e.to_string().chars().take(2048).collect(),
            });
        write(&mut stream, &Handshake { failure })
            .await
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("sending attachment handshake: {error}"),
                )
            })?;
        cluster::attachments::worker::transfer(&root, prepared?, stream, context.management)
            .await
            .map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("forwarding attachment response: {error}"),
                )
            })
    };
    let monitor = async {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if let Err(error) = control(&root, &request).await {
                break Err::<(), io::Error>(error);
            }
        }
    };
    let result = tokio::select! {
        result=work=>result,
        result=monitor=>result,
        // TCP FIN closes only the caller's write half. The TCP codec must
        // continue returning data until the guest also closes its write half.
        result=disconnected(descriptor),if disconnect_on_fin=>result,
        _=context.current.changed()=>Err(io::Error::new(io::ErrorKind::ConnectionAborted,"worker attachment session changed")),
    };
    request.action = Action::Close;
    let _ = control(&root, &request).await;
    result
}
