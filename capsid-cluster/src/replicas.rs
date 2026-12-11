use std::{collections::BTreeMap, time::Duration};

use capsid_client::Stream;
use capsid_cluster_protocol::REPLICA_ALPN;
use capsid_core::{ErrorReport as _, diagnostic, len_u64, units::MIB};
use capsid_durable_storage::{Peers, Reply, Request, Sending, Shards};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot};
use capsid_membership::{load_membership, p2p};
use capsid_model::{DurableClassId, NodeId, cluster::Role, durable::MAX_STORAGE_MIB};
use capsid_protocol::forwarding;
use tokio::{
    io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _},
    time,
};
use tokio_rustls::server;

use crate::private_services::RouteTable;

// How often the worker claims the shards that moved to its hosts.
const CLAIM_INTERVAL: Duration = Duration::from_secs(1);

// The way from this worker to the other workers that keep its shards'
// replicas: one connection per request, over the cluster's TLS.
pub(crate) struct ReplicaPeers {
    root: StateRoot,
}

impl ReplicaPeers {
    pub(crate) fn new(root: StateRoot) -> Self {
        Self { root }
    }

    async fn request(&self, node: NodeId, request: Request) -> Result<Reply> {
        let member = load_membership(&self.root, Role::Worker)?;
        let table = RouteTable::require(&self.root)?;
        let ingress = table.ingress.get(&node).copied().ok_or_else(|| {
            Error::busy(format!(
                "this worker has no route to worker {node}, which keeps a replica"
            ))
        })?;
        let socket = p2p::connect_data(&self.root, ingress).await?;
        let mut stream = capsid_cluster_protocol::connect_worker(
            &member.cluster,
            member.credentials(),
            node,
            REPLICA_ALPN,
            socket,
        )
        .await?;
        write_message(&mut stream, &request.encode()?).await?;
        Reply::decode(&read_message(&mut stream).await?)
    }
}

impl Peers for ReplicaPeers {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_> {
        Box::pin(self.request(node, request))
    }
}

async fn write_message(stream: &mut (impl AsyncWrite + Unpin), message: &[u8]) -> Result<()> {
    stream.write_u64(len_u64(message.len())).await?;
    stream.write_all(message).await?;
    stream.flush().await?;
    Ok(())
}

// The longest message between replicas: a whole object at the largest
// storage a class may have, and its header.
fn max_message_bytes() -> u64 {
    (u64::from(MAX_STORAGE_MIB) + 1) * MIB
}

async fn read_message(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let length = stream.read_u64().await?;
    let most = max_message_bytes();
    if length > most {
        return Err(Error::invalid(format!(
            "a replica message holds at most {most} bytes, not {length}"
        )));
    }

    let mut message = vec![0; usize::try_from(length)?];
    stream.read_exact(&mut message).await?;
    Ok(message)
}

// Takes one request from the worker of a shard's owner.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    shards: Shards,
    mut stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let member = load_membership(&root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("a replica request needs a worker certificate"))?;
    let from = capsid_identity::member_node(member.cluster.id, Role::Worker, certificate.as_ref())?;
    let message = capsid_host::with_deadline(
        forwarding::CONNECT_TIMEOUT,
        "replica request",
        read_message(&mut stream),
    )
    .await??;
    let request = Request::decode(&message)?;
    let reply = tokio::task::spawn_blocking(move || shards.serve(from, &request)).await??;
    write_message(&mut stream, &reply.encode()?).await?;
    stream.shutdown().await?;
    Ok(())
}

// Claims, every second, the shards that moved to this worker's hosts, so
// their storage is copied before their first request. A failure is logged
// when it first happens or changes.
pub(crate) fn claims(shards: Shards) -> ServiceTask<Error> {
    ServiceTask::spawn("durable shard claims", move |stop| async move {
        let mut logged: BTreeMap<(DurableClassId, u16), String> = BTreeMap::new();
        loop {
            let failures: BTreeMap<_, _> = shards
                .claim_owned()
                .await
                .into_iter()
                .map(|(key, error)| (key, error.report().to_string()))
                .collect();
            for ((class, shard), error) in &failures {
                if logged.get(&(*class, *shard)) != Some(error) {
                    diagnostic::warning!(
                        "claim of shard {shard} of durable class {class} failed: {error}"
                    );
                }
            }

            logged = failures;
            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                () = time::sleep(CLAIM_INTERVAL) => {}
            }
        }
    })
}
