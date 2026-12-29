use std::{io, net::SocketAddr, os::fd::AsFd, sync::Arc};

use capsid_client::Stream;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_durable_storage::Shards;
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot, net};
use capsid_identity::{Info, Membership, PeerDigest, peer_certificate};
use capsid_ledger_storage::Ledgers;
use capsid_membership::{load_membership, p2p::Origin};
use capsid_model::{
    NodeId,
    cluster::{Endpoint, Role},
};
use capsid_protocol::forwarding;
use tokio::net::TcpListener;
use tokio_rustls::{TlsAcceptor, rustls::CommonState, server::TlsStream};

use crate::{
    attachments::direct_worker,
    blobs::{self, BlobHolders},
    checkpoint_reads, durables,
    edge::{self, Shares},
    ledgers,
    private_calls::CallCounter,
    private_services, published_ports, replicas,
};

const MAX_CONNECTIONS: usize = 65_536;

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
    direct: direct_worker::Context,
    serving: Serving,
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
        serving,
    ))
}

// Serves a daemon's worker to its own host, and to the controller beside it,
// which passes on the connections of other hosts.
pub(crate) fn listen_local(
    root: StateRoot,
    direct: direct_worker::Context,
    serving: Serving,
) -> Result<ServiceTask<Error>> {
    let listener = net::bind_owned_socket(&root.ingress_socket())?;
    Ok(accept(root, listener, |_| Ok(()), direct, serving))
}

fn accept<L>(
    root: StateRoot,
    listener: L,
    configure: fn(&L::Stream) -> io::Result<()>,
    direct: direct_worker::Context,
    serving: Serving,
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
                let (root, direct, serving) = (root.clone(), direct.clone(), serving.clone());
                async move {
                    configure(&socket)?;
                    serve(root, socket, Some(direct), serving, None).await
                }
            },
        )
        .await;
        Ok(())
    })
}

// The two hosts of a connection: this worker, and the one that opened it, with
// the role its certificate names.
#[derive(Clone, Copy)]
pub(crate) struct Ends {
    pub here: NodeId,

    pub from: NodeId,

    pub role: Role,
}

impl Ends {
    fn create(
        root: &StateRoot,
        membership: &Membership,
        protocol: WorkerProtocol,
        connection: &CommonState,
        origin: Option<&Origin>,
    ) -> Result<Self> {
        let certificate = peer_certificate(connection, "a connection to a worker")?;
        let (role, from) = capsid_identity::member(membership.cluster.id, certificate)?;
        // Published ports are for proxies and publishers, and all else for workers.
        if (protocol == WorkerProtocol::Ingress) == (role == Role::Worker) {
            return Err(Error::denied(format!(
                "a {role} may not connect to a worker for {protocol}"
            )));
        }

        if let Some(origin) = origin {
            match role {
                Role::Worker => origin.worker(&PeerDigest::of(certificate))?,
                Role::Proxy => origin.proxy(from)?,
                Role::Controller => origin.controller()?,
            }
        }

        private_services::check_revoked(root, from, role)?;
        Ok(Self {
            here: membership.node(),
            from,
            role,
        })
    }
}

pub(crate) async fn serve<T>(
    root: StateRoot,
    socket: T,
    direct: Option<direct_worker::Context>,
    serving: Serving,
    origin: Option<Origin>,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    let membership = load_membership(&root, Role::Worker)?;
    let offered = WorkerProtocol::ALL
        .iter()
        .filter(|protocol| **protocol != WorkerProtocol::Attachment || direct.is_some())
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
    // A client brings a ticket, which the leader checks, and no certificate.
    if protocol == WorkerProtocol::Attachment {
        let direct = direct.ok_or_else(|| Error::unsupported("direct attachments unavailable"))?;
        return Box::pin(direct_worker::serve(root, stream, direct, origin)).await;
    }

    let ends = Ends::create(
        &root,
        &membership,
        protocol,
        stream.get_ref().1,
        origin.as_ref(),
    )?;
    let calls = serving.calls.clone();
    tokio::select! {
        served = handle(root.clone(), &membership.cluster, protocol, stream, ends, serving) => served,
        error = private_services::revoked(&root, &calls, ends.from, ends.role) => Err(error),
    }
}

// Serves a connection from another host of the cluster.
async fn handle<T>(
    root: StateRoot,
    cluster: &Info,
    protocol: WorkerProtocol,
    stream: TlsStream<T>,
    ends: Ends,
    serving: Serving,
) -> Result<()>
where
    T: Stream + AsFd + 'static,
{
    // Each protocol's handler is large; boxing keeps this dispatcher small.
    match protocol {
        WorkerProtocol::Attachment => Err(Error::internal("an attachment has no other host")),
        WorkerProtocol::Ingress => Box::pin(published_ports::incoming(root, ends, stream)).await,
        WorkerProtocol::PrivateService => {
            Box::pin(private_services::incoming(
                root,
                ends,
                serving.calls,
                stream,
            ))
            .await
        }
        WorkerProtocol::Edge => Box::pin(edge::incoming(root, ends, serving, stream)).await,
        WorkerProtocol::Durable => {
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
            Box::pin(replicas::incoming(
                root,
                cluster.clone(),
                ends,
                serving.shards,
                stream,
            ))
            .await
        }
        WorkerProtocol::Segment => {
            Box::pin(ledgers::incoming_segment(ends, serving.ledgers, stream)).await
        }
        WorkerProtocol::Ledger => {
            Box::pin(ledgers::incoming_calls(ends, serving.ledgers, stream)).await
        }
        WorkerProtocol::Checkpoint => {
            Box::pin(checkpoint_reads::incoming(root, ends, stream)).await
        }
        WorkerProtocol::Blob => {
            Box::pin(blobs::incoming(
                cluster.clone(),
                ends,
                serving.holders,
                stream,
            ))
            .await
        }
    }
}
