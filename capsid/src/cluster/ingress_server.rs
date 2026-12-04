use std::{
    net::SocketAddr,
    os::{fd::AsFd, unix::net::UnixStream},
    path::{Path, PathBuf},
    sync::Arc,
};

use capsid_client::Stream;
use capsid_host::{ServiceTask, net};
use capsid_identity::{PeerDigest, ScopedGrant};
use capsid_model::{
    cluster::{Endpoint, Role, WorkerSession},
    time::UnixMillis,
};
use capsid_protocol::forwarding;
use capsid_vmm::Purpose;
use tokio::{net::TcpListener, sync::watch};
use tokio_rustls::TlsAcceptor;

use capsid_proxy::ingress::credentials::{CLOCK_SKEW, GRANT_TTL, IngressGrant};
use capsid_attachment::direct;
use capsid_proxy::backend::Backend;
use crate::cluster::private_services;
use capsid_membership::{load_membership, p2p::Origin};
use capsid_error::{Error, Result};

const MAX_CONNECTIONS: usize = 16;

pub(crate) fn server_capable(root: &Path) -> Result<bool> {
    let membership = load_membership(root, Role::Worker)?;
    Ok(capsid_identity::serves_worker_name(
        &membership.certificate.certificate,
        membership.certificate.member.node,
    )?)
}

pub(crate) async fn listen(
    root: PathBuf,
    endpoint: Endpoint,
    direct: Option<crate::cluster::attachments::direct_worker::Context>,
    private: Option<watch::Receiver<Option<WorkerSession>>>,
) -> Result<ServiceTask<Error>> {
    if !server_capable(&root)? {
        return Err(Error::unsupported(
            "worker certificate lacks ingress identity; upgrade the controller and renew credentials",
        ));
    }

    let listener = TcpListener::bind(SocketAddr::from(endpoint)).await?;
    Ok(ServiceTask::spawn(
        "worker ingress listener",
        move |stop| async move {
            Ok(net::serve_connections(
                listener,
                MAX_CONNECTIONS,
                stop,
                "worker ingress",
                move |socket| serve(root.clone(), socket, direct.clone(), private.clone(), None),
            )
            .await?)
        },
    ))
}

pub(crate) async fn serve<T>(
    root: PathBuf,
    socket: T,
    direct: Option<crate::cluster::attachments::direct_worker::Context>,
    private: Option<watch::Receiver<Option<WorkerSession>>>,
    origin: Option<Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let membership = load_membership(&root, Role::Worker)?;
    let mut config = capsid_identity::node_server(
        &membership.cluster,
        &membership.certificate.certificate,
        &membership.key,
        vec![capsid_cluster_protocol::INGRESS_ALPN.to_vec()],
    )?;
    if private.is_some() {
        config.alpn_protocols.push(capsid_cluster_protocol::PRIVATE_SERVICE_ALPN.to_vec());
    }

    if direct.is_some() {
        config.alpn_protocols.push(direct::ALPN.to_vec());
    }

    let stream = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "ingress TLS accept",
        TlsAcceptor::from(Arc::new(config)).accept(socket),
    )
    .await??;
    if stream.get_ref().1.alpn_protocol() == Some(capsid_cluster_protocol::PRIVATE_SERVICE_ALPN) {
        if let Some(origin) = &origin {
            let certificate = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| Error::denied("private source certificate missing"))?;
            origin.worker(&PeerDigest::of(certificate.as_ref()))?;
        }

        let private = private.ok_or_else(|| Error::unsupported("private services unavailable"))?;
        // Each protocol's handler is large; boxing keeps this dispatcher small.
        return Box::pin(private_services::incoming(root, stream, private)).await;
    }

    if stream.get_ref().1.alpn_protocol() == Some(direct::ALPN) {
        let direct = direct.ok_or_else(|| Error::unsupported("direct attachments unavailable"))?;
        return Box::pin(crate::cluster::attachments::direct_worker::serve(root, stream, direct, origin)).await;
    }

    if stream.get_ref().1.alpn_protocol() != Some(capsid_cluster_protocol::INGRESS_ALPN) {
        return Err(Error::denied("ingress capsid_cluster_protocol::INGRESS_ALPN required"));
    }

    if let Some(origin) = &origin {
        origin.proxy(None)?;
    }

    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("ingress client certificate required"))?;
    let (grant, expires) = IngressGrant::read(certificate.as_ref())?;
    if grant.cluster != membership.cluster.id || grant.node != membership.certificate.member.node {
        return Err(Error::denied(
            "ingress grant belongs to another worker or cluster",
        ));
    }

    let remaining = expires.duration_since(UnixMillis::now());
    if remaining.is_zero() || remaining > GRANT_TTL + CLOCK_SKEW {
        return Err(Error::denied("ingress grant lifetime is invalid"));
    }

    let guest = tokio::task::spawn_blocking(move || guest(&root, &grant)).await??;
    let mut guest = tokio::net::UnixStream::from_std(guest)?;
    let mut stream = stream;
    // Certificate expiry bounds new admissions. Established TCP sessions survive refresh.
    Ok(net::relay(&mut stream, &mut guest).await?)
}

fn guest(root: &Path, grant: &IngressGrant) -> Result<UnixStream> {
    let backend = Backend {
        node: grant.node,
        instance: grant.instance,
        attempt: grant.attempt,
        port: grant.port,
    };
    backend.open(root, |running| {
        if running.instance.publisher != Some(grant.workload)
            || !running
                .instance
                .spec
                .published_ports
                .iter()
                .any(|port| port.guest_port == grant.port)
            || running.config.publisher != Some(grant.workload)
            || !matches!(running.config.purpose, Purpose::Application)
        {
            return Err(Error::denied(
                "ingress grant differs from accepted execution ownership",
            ));
        }
        Ok(())
    })
}

// Remote routes are opened from the thread-based publication relay, which has no
// runtime of its own, so the client owns one.
