use std::{
    future, io,
    net::SocketAddr,
    os::{fd::AsFd, unix::net::UnixStream},
    sync::Arc,
};

use capsid_client::Stream;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net};
use capsid_identity::{Membership, PeerDigest, ScopedGrant, grant_live, peer_certificate};
use capsid_ledger_storage::Ledgers;
use capsid_membership::{load_membership, p2p::Origin};
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
    time::UnixMillis,
};
use capsid_protocol::forwarding;
use capsid_proxy::{
    backend::Backend,
    ingress::{GRANT_TTL, IngressGrant},
};
use capsid_runtime::Purpose;
use tokio::{
    net::{TcpListener, UnixStream as TokioUnixStream},
    task,
};
use tokio_rustls::{TlsAcceptor, rustls::CommonState, server::TlsStream};

use crate::{
    attachments::direct_worker,
    blobs::{self, BlobHolders},
    checkpoint_reads, durables,
    edge::{self, Shares},
    ledgers,
    private_calls::CallCounter,
    private_services, replicas,
};

const MAX_CONNECTIONS: usize = 1024;

// What requests from other workers to this one's replicas need.
#[derive(Clone)]
pub(crate) struct Serving {
    pub(crate) calls: CallCounter,

    pub(crate) shares: Shares,

    pub(crate) shards: Shards,

    pub(crate) ledgers: Ledgers,

    pub(crate) holders: BlobHolders,
}

pub(crate) fn server_capable(root: &StateRoot) -> Result<bool> {
    let membership = load_membership(root, Role::Worker)?;
    Ok(capsid_identity::serves_worker_name(
        &membership.certificate.certificate,
        membership.node(),
    )?)
}

pub(crate) async fn listen(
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
    Ok(accept(
        root,
        listener,
        net::configure_socket,
        direct,
        private,
    ))
}

// Serves a daemon's worker to its own host, and to the controller beside it,
// which passes on the connections of other hosts.
pub(crate) fn listen_local(
    root: StateRoot,
    direct: direct_worker::Context,
    private: Serving,
) -> Result<ServiceTask<Error>> {
    let listener = net::bind_owned_socket(&root.ingress_socket())?;
    Ok(accept(
        root,
        listener,
        |_| Ok(()),
        Some(direct),
        Some(private),
    ))
}

fn accept<L>(
    root: StateRoot,
    listener: L,
    configure: fn(&L::Stream) -> io::Result<()>,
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
            move |socket| {
                let (root, direct, private) = (root.clone(), direct.clone(), private.clone());
                async move {
                    configure(&socket)?;
                    serve(root, socket, direct, private, None).await
                }
            },
        )
        .await;
        Ok(())
    })
}

// The two workers of a connection: this one, and the one that opened it.
#[derive(Clone, Copy)]
pub(crate) struct Ends {
    pub here: NodeId,

    pub from: NodeId,
}

impl Ends {
    fn create(
        root: &StateRoot,
        membership: &Membership,
        connection: &CommonState,
        origin: Option<&Origin>,
    ) -> Result<Self> {
        let certificate = peer_certificate(connection, "a connection between workers")?;
        if let Some(origin) = origin {
            origin.worker(&PeerDigest::of(certificate))?;
        }

        let from = capsid_identity::member_node(membership.cluster.id, Role::Worker, certificate)?;
        private_services::check_revoked(root, from, Role::Worker)?;
        Ok(Self {
            here: membership.node(),
            from,
        })
    }
}

pub(crate) async fn serve<T>(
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
    let offered = WorkerProtocol::ALL
        .iter()
        .filter(|protocol| match protocol {
            WorkerProtocol::Ingress => true,
            WorkerProtocol::Attachment => direct.is_some(),
            _ => private.is_some(),
        })
        .map(|protocol| protocol.alpn().to_vec())
        .collect();
    let config = capsid_identity::node_server(
        &membership.cluster,
        &membership.certificate.certificate,
        &membership.key,
        offered,
    )?;
    let stream = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "ingress TLS accept",
        TlsAcceptor::from(Arc::new(config)).accept(socket),
    )
    .await??;
    let protocol = stream
        .get_ref()
        .1
        .alpn_protocol()
        .and_then(WorkerProtocol::parse)
        .ok_or_else(|| Error::denied("a connection to a worker names its protocol"))?;
    // Who attaches directly shows a voucher instead.
    if protocol != WorkerProtocol::Attachment {
        peer_certificate(stream.get_ref().1, "a connection between workers")?;
    }

    let ends = Ends::create(&root, &membership, stream.get_ref().1, origin.as_ref());
    let calls = private.as_ref().map(|serving| serving.calls.clone());
    let cut_off = {
        let (root, from) = (root.clone(), ends.as_ref().ok().map(|ends| ends.from));
        async move {
            match (calls, from) {
                (Some(calls), Some(from)) => {
                    private_services::revoked(&root, &calls, from, Role::Worker).await
                }
                _ => future::pending().await,
            }
        }
    };
    let serving = private.ok_or_else(|| Error::unsupported("private services unavailable"));
    tokio::select! {
        served = handle(root, &membership, protocol, stream, direct, (ends, serving), origin) => served,
        error = cut_off => Err(error),
    }
}

async fn handle<T>(
    root: StateRoot,
    membership: &Membership,
    protocol: WorkerProtocol,
    stream: TlsStream<T>,
    direct: Option<direct_worker::Context>,
    (ends, serving): (Result<Ends>, Result<Serving>),
    origin: Option<Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    // Each protocol's handler is large; boxing keeps this dispatcher small.
    match protocol {
        WorkerProtocol::Attachment => {
            let direct =
                direct.ok_or_else(|| Error::unsupported("direct attachments unavailable"))?;
            Box::pin(direct_worker::serve(root, stream, direct, origin)).await
        }
        WorkerProtocol::Ingress => {
            Box::pin(relay_published(root, membership, stream, origin)).await
        }
        WorkerProtocol::PrivateService => {
            let (ends, serving) = (ends?, serving?);
            Box::pin(private_services::incoming(
                root,
                ends,
                serving.calls,
                stream,
            ))
            .await
        }
        WorkerProtocol::Edge => {
            let (ends, serving) = (ends?, serving?);
            Box::pin(edge::incoming(root, ends, serving, stream)).await
        }
        WorkerProtocol::Durable => {
            let (ends, serving) = (ends?, serving?);
            Box::pin(durables::incoming(
                root,
                ends,
                serving.shards,
                serving.calls,
                stream,
            ))
            .await
        }
        WorkerProtocol::Replica => {
            let (ends, serving) = (ends?, serving?);
            let cluster = membership.cluster.clone();
            Box::pin(replicas::incoming(
                root,
                cluster,
                ends,
                serving.shards,
                stream,
            ))
            .await
        }
        WorkerProtocol::Segment => {
            let (ends, serving) = (ends?, serving?);
            Box::pin(ledgers::incoming_segment(ends, serving.ledgers, stream)).await
        }
        WorkerProtocol::Ledger => {
            let (ends, serving) = (ends?, serving?);
            Box::pin(ledgers::incoming_calls(ends, serving.ledgers, stream)).await
        }
        WorkerProtocol::Checkpoint => {
            let ends = ends?;
            Box::pin(checkpoint_reads::incoming(root, ends, stream)).await
        }
        WorkerProtocol::Blob => {
            let ends = ends?;
            let cluster = membership.cluster.clone();
            Box::pin(blobs::incoming(cluster, ends, serving?.holders, stream)).await
        }
    }
}

// Carries a service proxy's connection to the port its grant names.
async fn relay_published<T>(
    root: StateRoot,
    membership: &Membership,
    mut stream: TlsStream<T>,
    origin: Option<Origin>,
) -> Result<()>
where
    T: Stream + 'static,
{
    if let Some(origin) = &origin {
        origin.proxy(None)?;
    }

    let certificate = peer_certificate(stream.get_ref().1, "a published port")?;
    let (grant, expires_at) = IngressGrant::read(certificate)?;
    if grant.cluster != membership.cluster.id || grant.node != membership.node() {
        return Err(Error::denied(
            "ingress grant belongs to another worker or cluster",
        ));
    }

    if !grant_live(expires_at, UnixMillis::now(), GRANT_TTL) {
        return Err(Error::denied("ingress grant lifetime is invalid"));
    }

    let guest = task::spawn_blocking(move || guest(&root, &grant)).await??;
    let mut guest = TokioUnixStream::from_std(guest)?;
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
