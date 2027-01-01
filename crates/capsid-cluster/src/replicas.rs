use std::time::Duration;

use capsid_client::Stream;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, RepeatedBy},
    units::MIB,
};
use capsid_durable_storage::{Message, Reply, Request, Shards};
use capsid_error::{Error, Result};
use capsid_host::{ServiceTask, StateRoot};
use capsid_identity::Info;
use capsid_model::{NodeId, durable::MAX_STORAGE_MIB};
use capsid_quorum::{Peers, Sending};
use tokio::{task, time};
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends,
    peer_connections::{self, PeerConnections, SHORT_ANSWER_BYTES},
    vouchers,
};

// How often the worker claims the shards that moved to its hosts.
const CLAIM_INTERVAL: Duration = Duration::from_secs(1);

// The longest message between replicas: a whole object at the largest
// storage a class may have, and its header.
const MAX_MESSAGE_BYTES: u64 = (MAX_STORAGE_MIB as u64 + 1) * MIB;

// What is reserved for a copy that another worker sends, whose size nothing
// says before: half of what a connection carries, so that two large ones never
// share a connection while small ones still follow each other on it.
const COPY_BYTES: u64 = 128 * MIB;

// `Shards` gives up sooner, by what it asks for.
const REQUEST_TIMEOUT: Duration = Duration::from_mins(3);

// The way from this worker to the other workers that keep its shards'
// replicas. Whole objects travel on connections of their own, so that no commit
// waits behind one.
pub(crate) struct ReplicaPeers {
    commits: PeerConnections,

    copies: PeerConnections,
}

impl ReplicaPeers {
    pub(crate) fn new(root: StateRoot) -> Self {
        let connections =
            |root| PeerConnections::new(root, WorkerProtocol::Replica, MAX_MESSAGE_BYTES);
        Self {
            commits: connections(root.clone()),
            copies: connections(root),
        }
    }
}

impl Peers<Message, Reply> for ReplicaPeers {
    fn send(&self, node: NodeId, message: Message) -> Sending<'_, Reply> {
        Box::pin(async move {
            let (connections, expected) = match message.request {
                Request::Claim { .. } | Request::Apply { .. } => {
                    (&self.commits, SHORT_ANSWER_BYTES)
                }
                Request::Install { .. } => (&self.copies, SHORT_ANSWER_BYTES),
                Request::Fetch { .. } => (&self.copies, COPY_BYTES),
            };
            let reply = connections
                .call(node, message.encode()?, expected, REQUEST_TIMEOUT)
                .await?;
            Reply::decode(&reply)
        })
    }
}

// Serves the requests of the workers that write to the shards kept here.
pub(crate) async fn incoming<T>(
    root: StateRoot,
    cluster: Info,
    Ends { from, .. }: Ends,
    shards: Shards,
    stream: TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    peer_connections::serve(stream, MAX_MESSAGE_BYTES, move |message| {
        let (root, cluster, shards) = (root.clone(), cluster.clone(), shards.clone());
        async move {
            let Message { request, voucher } = Message::decode(&message)?;
            task::spawn_blocking(move || {
                let seat = voucher
                    .map(|voucher| vouchers::open(&root, &cluster, &voucher, Some(from)))
                    .transpose()?;
                shards.serve(from, &request, seat.as_ref())
            })
            .await??
            .encode()
        }
    })
    .await
}

// Claims, every second, the shards that moved to this worker's hosts, so
// their storage is copied before their first request.
pub(crate) fn claims(shards: Shards) -> ServiceTask<Error> {
    ServiceTask::spawn("durable shard claims", move |stop| async move {
        let mut logged = RepeatedBy::at(Level::Warning);
        loop {
            let failures = shards.claim_owned().await;
            logged.retain(|key| failures.iter().any(|(failed, _)| failed == key));
            for ((class, shard), error) in &failures {
                logged.update(
                    (*class, *shard),
                    &format!("claim of shard {shard} of durable class {class}"),
                    Some(error.report().to_string()),
                );
            }

            tokio::select! {
                () = stop.cancelled() => return Ok(()),
                () = time::sleep(CLAIM_INTERVAL) => {}
            }
        }
    })
}
