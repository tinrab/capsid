use std::{
    net::SocketAddr,
    os::{fd::AsFd, unix::net::UnixStream},
    sync::Arc,
};

use capsid_attachment::direct;
use capsid_client::Stream;
use capsid_cluster_protocol::{
    BLOB_ALPN, CHECKPOINT_ALPN, DURABLE_ALPN, EDGE_ALPN, LEDGER_ALPN, PRIVATE_SERVICE_ALPN,
    REPLICA_ALPN, SEGMENT_ALPN,
};
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net};
use capsid_identity::{PeerDigest, ScopedGrant, grant_live};
use capsid_ledger_storage::Ledgers;
use capsid_membership::{load_membership, p2p::Origin};
use capsid_model::{
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::forwarding;
use capsid_proxy::{
    backend::Backend,
    ingress::credentials::{GRANT_TTL, IngressGrant},
};
use capsid_runtime::Purpose;
use tokio::{
    net::{TcpListener, UnixStream as TokioUnixStream},
    task,
};
use tokio_rustls::TlsAcceptor;

use crate::{
    attachments::direct_worker,
    blobs, checkpoint_reads, durables,
    edge::{self, Shares},
    ledgers,
    private_calls::CallCounter,
    private_services, replicas,
};

const MAX_CONNECTIONS: usize = 1024;

// What requests from other workers to this one's replicas need.
#[derive(Clone)]
pub struct Serving {
    pub(crate) calls: CallCounter,
    pub(crate) shares: Shares,
    pub(crate) shards: Shards,
    pub(crate) ledgers: Ledgers,
}

pub fn server_capable(root: &StateRoot) -> Result<bool> {
    let membership = load_membership(root, Role::Worker)?;
    Ok(capsid_identity::serves_worker_name(
        &membership.certificate.certificate,
        membership.certificate.member.node,
    )?)
}

pub async fn listen(
    root: StateRoot,
    endpoint: Endpoint,
    direct: Option<direct_worker::Context>,
    private: Option<Serving>,
) -> Result<ServiceTask<Error>> {
    if !server_capable(&root)? {
        return Err(Error::unsupported(
            "worker certificate lacks ingress identity; upgrade the controller and renew credentials",
        ));
    }

    let listener = TcpListener::bind(SocketAddr::from(endpoint)).await?;
    Ok(accept(root, listener, direct, private))
}

// Serves a daemon's worker to its own host, and to the controller beside it,
// which passes on the connections of other hosts.
pub fn listen_local(
    root: StateRoot,
    direct: direct_worker::Context,
    private: Serving,
) -> Result<ServiceTask<Error>> {
    let listener = net::bind_owned_socket(&root.ingress_socket())?;
    Ok(accept(root, listener, Some(direct), Some(private)))
}

fn accept<L>(
    root: StateRoot,
    listener: L,
    direct: Option<direct_worker::Context>,
    private: Option<Serving>,
) -> ServiceTask<Error>
where
    L: net::Accept + Send + 'static,
    L::Stream: Stream + AsFd,
{
    ServiceTask::spawn("worker ingress listener", move |stop| async move {
        net::serve_connections(
            listener,
            MAX_CONNECTIONS,
            stop,
            "worker ingress",
            move |socket| serve(root.clone(), socket, direct.clone(), private.clone(), None),
        )
        .await;
        Ok(())
    })
}

pub async fn serve<T>(
    root: StateRoot,
    socket: T,
    direct: Option<direct_worker::Context>,
    private: Option<Serving>,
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
        config.alpn_protocols.extend([
            PRIVATE_SERVICE_ALPN.to_vec(),
            EDGE_ALPN.to_vec(),
            DURABLE_ALPN.to_vec(),
            REPLICA_ALPN.to_vec(),
            SEGMENT_ALPN.to_vec(),
            LEDGER_ALPN.to_vec(),
            CHECKPOINT_ALPN.to_vec(),
            BLOB_ALPN.to_vec(),
        ]);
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
    let protocol = stream.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
    let edge = protocol.as_deref() == Some(EDGE_ALPN);
    let durable = protocol.as_deref() == Some(DURABLE_ALPN);
    let replica = protocol.as_deref() == Some(REPLICA_ALPN);
    let segment = protocol.as_deref() == Some(SEGMENT_ALPN);
    let ledger = protocol.as_deref() == Some(LEDGER_ALPN);
    let checkpoint = protocol.as_deref() == Some(CHECKPOINT_ALPN);
    let blob = protocol.as_deref() == Some(BLOB_ALPN);
    if edge
        || durable
        || replica
        || segment
        || ledger
        || checkpoint
        || blob
        || protocol.as_deref() == Some(PRIVATE_SERVICE_ALPN)
    {
        if let Some(origin) = &origin {
            let certificate = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|c| c.first())
                .ok_or_else(|| Error::denied("private source certificate missing"))?;
            origin.worker(&PeerDigest::of(certificate.as_ref()))?;
        }

        let Serving {
            calls,
            shares,
            shards,
            ledgers,
        } = private.ok_or_else(|| Error::unsupported("private services unavailable"))?;
        if edge {
            return Box::pin(edge::incoming(root, shares, calls, shards, stream)).await;
        }

        if durable {
            return Box::pin(durables::incoming(root, shards, calls, stream)).await;
        }

        if replica {
            return Box::pin(replicas::incoming(root, shards, stream)).await;
        }

        if segment {
            return Box::pin(ledgers::incoming_segment(root, ledgers, stream)).await;
        }

        if ledger {
            return Box::pin(ledgers::incoming_calls(root, ledgers, stream)).await;
        }

        if checkpoint {
            return Box::pin(checkpoint_reads::incoming(root, stream)).await;
        }

        if blob {
            return Box::pin(blobs::incoming(root, stream)).await;
        }

        // Each protocol's handler is large; boxing keeps this dispatcher small.
        return Box::pin(private_services::incoming(root, calls, stream)).await;
    }

    if stream.get_ref().1.alpn_protocol() == Some(direct::ALPN) {
        let direct = direct.ok_or_else(|| Error::unsupported("direct attachments unavailable"))?;
        return Box::pin(direct_worker::serve(root, stream, direct, origin)).await;
    }

    if stream.get_ref().1.alpn_protocol() != Some(capsid_cluster_protocol::INGRESS_ALPN) {
        return Err(Error::denied("ingress ALPN required"));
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

    if !grant_live(expires, UnixMillis::now(), GRANT_TTL) {
        return Err(Error::denied("ingress grant lifetime is invalid"));
    }

    let guest = task::spawn_blocking(move || guest(&root, &grant)).await??;
    let mut guest = TokioUnixStream::from_std(guest)?;
    let mut stream = stream;
    // Certificate expiry bounds new admissions. Established TCP sessions survive refresh.
    Ok(net::relay(&mut stream, &mut guest).await?)
}

fn guest(root: &StateRoot, grant: &IngressGrant) -> Result<UnixStream> {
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
