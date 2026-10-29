use crate::versions;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::http::Method;

use super::{Approval, Check, Pool, Registration, multiplex};
use crate::cluster::attachments::direct::{read, write};
use crate::cluster::{Role, transport, worker::load_membership_as};
use crate::domain::AgentTag;

async fn approve(root: &Path, request: &Check) -> io::Result<Approval> {
    let member = load_membership_as(root, Role::Proxy)?;
    let approval: Approval = tokio::time::timeout(
        Duration::from_secs(3),
        transport::request(
            &member.cluster,
            Some((&member.certificate.certificate, &member.key)),
            Method::POST,
            "/proxy/v1/outbound",
            request,
        ),
    )
    .await
    .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    if approval.version != versions::CLUSTER
        || approval.relay != member.certificate.member.node
        || approval.relay_agent != request.relay_agent
        || approval.session != request.session
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "outbound approval changed identity",
        ));
    }
    Ok(approval)
}

async fn monitor(root: &Path, request: &Check) -> io::Result<()> {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        approve(root, request).await?;
    }
}

pub(in crate::cluster) async fn accept<T>(
    root: &Path,
    agent: AgentTag,
    endpoint: SocketAddr,
    mut socket: tokio_rustls::server::TlsStream<T>,
    pool: Arc<Pool>,
) -> io::Result<()>
where
    T: crate::client::Stream + 'static,
{
    let certificate = socket
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::PermissionDenied,
                "worker certificate required",
            )
        })?;
    let peer = crate::cluster::digest(certificate.as_ref());
    let registration: Registration =
        tokio::time::timeout(Duration::from_secs(3), read(&mut socket))
            .await
            .map_err(io::Error::other)??;
    if registration.version != versions::CLUSTER {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsupported outbound registration",
        ));
    }
    let check = Check {
        version: versions::CLUSTER,
        relay_agent: agent,
        endpoint,
        worker_peer: peer,
        session: registration.session,
    };
    let approval = approve(root, &check).await?;
    let (handle, mut incoming, driver) = multiplex::channel();
    let owner = pool.register(registration.session, handle)?;
    write(&mut socket, &approval).await?;
    let driver = driver.run(socket, yamux::Mode::Server);
    let monitor = monitor(root, &check);
    tokio::pin!(driver, monitor);
    loop {
        tokio::select! {
            _ = owner.stop.cancelled() => return Err(io::ErrorKind::ConnectionAborted.into()),
            result = &mut driver => return result,
            result = &mut monitor => return result,
            // Only the relay opens data streams. A worker cannot use its
            // registration to request arbitrary forwarding or management access.
            Some(stream) = incoming.recv() => drop(stream),
        }
    }
}
