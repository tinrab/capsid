// Ledgers between workers: the segment log's requests from a sequencer to
// the workers that keep its replicas, what a worker asks the sequencers of the
// shards that its sandboxes and its own shards depend on, and the pages in which
// the leader tells a worker of the shards.

use std::time::Duration;

use capsid_client::Stream;
use capsid_cluster_protocol::{self as protocol, Route, WorkerProtocol};
use capsid_core::units::SECOND_MS;
use capsid_error::Result;
use capsid_host::StateRoot;
use capsid_ledger_storage::{Ask, Bodies, Ledgers, Sequencers, Telling, Told};
use capsid_model::{
    LedgerId, NodeId,
    cluster::WorkerSession,
    ledger::{Call, MAX_MESSAGE_BYTES, MAX_WAIT_MS, ShardPage},
};
use capsid_protocol::entries;
use capsid_quorum::{Peers, Sending};
use capsid_segment_log::{Reply, Request};
use serde::{Deserialize, Serialize};
use tokio_rustls::server::TlsStream;

use crate::{
    ingress_server::Ends,
    peer_connections::{self, PeerConnections, SHORT_ANSWER_BYTES},
};

// The sequencer gives up on a replica sooner, and sends the entries again.
const SEGMENT_TIMEOUT: Duration = Duration::from_secs(30);

// A read may wait `MAX_WAIT_MS` for new entries, and an append for a majority.
const CALL_TIMEOUT: Duration = Duration::from_millis(MAX_WAIT_MS + 15 * SECOND_MS);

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
