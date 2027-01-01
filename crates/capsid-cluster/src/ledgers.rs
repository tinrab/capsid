// Ledgers between workers: the segment log's requests from a sequencer to
// the workers that keep its replicas, what a worker asks the sequencers of the
// shards that its sandboxes and its own shards depend on, and what it asks the
// leader about them.

use std::time::Duration;

use capsid_client::Stream;
use capsid_cluster_protocol::{self as protocol, Route, WorkerProtocol};
use capsid_core::units::SECOND_MS;
use capsid_error::Result;
use capsid_host::{StateRoot, secret::SealingKey};
use capsid_ledger_storage::{
    Ask, Asking, Bodies, LedgerAuthority, Ledgers, Sequencers, Telling, Told,
};
use capsid_membership::MemberLink;
use capsid_model::{
    LedgerId, NodeId, ShardId,
    cluster::WorkerSession,
    ledger::{Call, MAX_MESSAGE_BYTES, MAX_WAIT_MS, ShardPage},
};
use capsid_protocol::entries;
use capsid_quorum::{Peers, Sending};
use capsid_segment_log::{Reply, Request};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends,
    peer_connections::{self, PeerConnections, SHORT_ANSWER_BYTES},
    polling::current_session,
};

// The sequencer gives up on a replica sooner, and sends the entries again.
const SEGMENT_TIMEOUT: Duration = Duration::from_secs(30);

// A read may wait `MAX_WAIT_MS` for new entries, and an append for a majority.
const CALL_TIMEOUT: Duration = Duration::from_millis(MAX_WAIT_MS + 15 * SECOND_MS);

const LEADER_TIMEOUT: Duration = Duration::from_secs(10);

// Asks the leader for the shards of a ledger that changed after a version.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ShardsRequest {
    pub session: WorkerSession,

    pub ledger: LedgerId,

    pub after: u64,
}

impl protocol::Call for ShardsRequest {
    type Reply = ShardPage;

    fn route(&self) -> Route {
        Route::LedgerShards
    }
}

// Asks for the data key of a shard that the worker keeps.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KeyRequest {
    pub session: WorkerSession,

    pub shard: ShardId,
}

impl protocol::Call for KeyRequest {
    type Reply = Vec<u8>;

    fn route(&self) -> Route {
        Route::LedgerKey
    }
}

// Asks how far the named readers of a shard are that the worker sequences.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FloorRequest {
    pub session: WorkerSession,

    pub shard: ShardId,
}

impl protocol::Call for FloorRequest {
    type Reply = Option<u64>;

    fn route(&self) -> Route {
        Route::LedgerFloor
    }
}

// The leader, over the member's connection to it. An open replica keeps its
// key, and nobody keeps where the readers are.
pub(crate) struct LeaderLedgers {
    link: MemberLink,

    session: watch::Receiver<Option<WorkerSession>>,
}

impl LeaderLedgers {
    pub(crate) fn new(link: MemberLink, session: watch::Receiver<Option<WorkerSession>>) -> Self {
        Self { link, session }
    }

    async fn ask<C: protocol::Call>(
        &self,
        what: &str,
        call: impl FnOnce(WorkerSession) -> C,
    ) -> Result<C::Reply> {
        let call = call(current_session(&self.session)?);
        capsid_host::with_deadline(LEADER_TIMEOUT, what, self.link.call(&call)).await?
    }
}

impl LedgerAuthority for LeaderLedgers {
    fn key(&self, shard: ShardId) -> Asking<'_, SealingKey> {
        Box::pin(async move {
            let key = self
                .ask("ledger key", |session| KeyRequest { session, shard })
                .await?;
            Ok(SealingKey::from_bytes(&key)?)
        })
    }

    fn floor(&self, shard: ShardId) -> Asking<'_, Option<u64>> {
        Box::pin(
            self.ask("position of the readers", move |session| FloorRequest {
                session,
                shard,
            }),
        )
    }
}

// The way from this worker's sequencers to the replicas on other workers.
pub(crate) struct SegmentPeers {
    pool: PeerConnections,
}

impl SegmentPeers {
    pub(crate) fn new(root: StateRoot) -> Self {
        Self {
            pool: PeerConnections::new(root, WorkerProtocol::Segment, MAX_MESSAGE_BYTES),
        }
    }
}

impl Peers<Request, Reply> for SegmentPeers {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move {
            let expected = match request {
                Request::Fetch { .. } | Request::FetchSnapshot { .. } => MAX_MESSAGE_BYTES,
                _ => SHORT_ANSWER_BYTES,
            };
            let reply = self
                .pool
                .call(node, request.encode()?, expected, SEGMENT_TIMEOUT)
                .await?;
            Reply::decode(&reply)
        })
    }
}

// The way to the sequencers on other workers.
pub(crate) struct SequencerPeers {
    pool: PeerConnections,
}

impl SequencerPeers {
    pub(crate) fn new(root: StateRoot) -> Self {
        Self {
            pool: PeerConnections::new(root, WorkerProtocol::Ledger, MAX_MESSAGE_BYTES),
        }
    }

    async fn send(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Result<(Told, Bodies)> {
        let message = entries::encode_message(&ask, &bodies)?;
        let reads = matches!(
            ask,
            Ask::Read { .. }
                | Ask::Call {
                    call: Call::Read { .. },
                    ..
                }
        );
        let reply = if reads {
            self.pool
                .watch(node, message, MAX_MESSAGE_BYTES, CALL_TIMEOUT)
                .await?
        } else {
            let expected = match ask {
                Ask::Tails { .. }
                | Ask::Call {
                    call: Call::GetSnapshot { .. },
                    ..
                } => MAX_MESSAGE_BYTES,
                _ => SHORT_ANSWER_BYTES,
            };
            self.pool
                .call(node, message, expected, CALL_TIMEOUT)
                .await?
        };
        Ok(entries::decode_message(&reply)?)
    }
}

impl Sequencers for SequencerPeers {
    fn ask(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Telling<'_> {
        Box::pin(self.send(node, ask, bodies))
    }
}

// Serves a sequencer's requests to this worker's replicas.
pub(crate) async fn incoming_segment<T>(
    Ends { from, .. }: Ends,
    ledgers: Ledgers,
    stream: TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    peer_connections::serve(stream, MAX_MESSAGE_BYTES, move |message| {
        let ledgers = ledgers.clone();
        async move {
            let request = Request::decode(&message)?;
            ledgers.serve(from, request).await?.encode()
        }
    })
    .await
}

// Serves what another worker asks of the shards this worker sequences.
pub(crate) async fn incoming_calls<T>(
    Ends { from, .. }: Ends,
    ledgers: Ledgers,
    stream: TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    peer_connections::serve(stream, MAX_MESSAGE_BYTES, move |message| {
        let ledgers = ledgers.clone();
        async move {
            let (ask, bodies): (Ask, _) = entries::decode_message(&message)?;
            let (told, bodies) = ledgers.answer(from, ask, bodies).await?;
            Ok(entries::encode_message(&told, &bodies)?)
        }
    })
    .await
}
