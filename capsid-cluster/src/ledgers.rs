// Ledgers between workers: the segment log's requests from a sequencer to
// the workers that keep its replicas, and calls from a worker whose sandboxes
// bind a ledger to its sequencer.

use std::time::Duration;

use capsid_client::Stream;
use capsid_cluster_protocol::WorkerProtocol;
use capsid_core::units::SECOND_MS;
use capsid_error::{Error, Result};
use capsid_guest_gateway::ledgers::{Calling, LedgerCalls};
use capsid_host::StateRoot;
use capsid_ledger_storage::Ledgers;
use capsid_model::{
    LedgerId, NodeId,
    ledger::{Answer, Call, MAX_MESSAGE_BYTES, MAX_WAIT_MS},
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

// A call to a ledger's sequencer, as one worker sends it to another.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Called {
    ledger: LedgerId,

    call: Call,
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

// The way from this worker's sandboxes to the sequencers of the ledgers they
// bind: this worker's own, or another's.
pub(crate) struct LedgerClient {
    ledgers: Ledgers,

    pool: PeerConnections,
}

impl LedgerClient {
    pub(crate) fn new(root: StateRoot, ledgers: Ledgers) -> Self {
        Self {
            ledgers,
            pool: PeerConnections::new(root, WorkerProtocol::Ledger, MAX_MESSAGE_BYTES),
        }
    }

    async fn send(
        &self,
        ledger: LedgerId,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let node = self
            .ledgers
            .node()
            .ok_or_else(|| Error::busy("this worker has no routes yet"))?;
        let route = self.ledgers.route_of(ledger).ok_or_else(|| {
            Error::busy(format!("this worker has no route for ledger {ledger} yet"))
        })?;
        if route.sequencer == node {
            return self.ledgers.call(node, ledger, call, bodies).await;
        }

        let expected = match call {
            Call::Read { .. } | Call::GetSnapshot { .. } => MAX_MESSAGE_BYTES,
            _ => SHORT_ANSWER_BYTES,
        };
        let message = entries::encode_message(&Called { ledger, call }, &bodies)?;
        let reply = self
            .pool
            .call(route.sequencer, message, expected, CALL_TIMEOUT)
            .await?;
        Ok(entries::decode_message(&reply)?)
    }
}

impl LedgerCalls for LedgerClient {
    fn call(&self, ledger: LedgerId, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(self.send(ledger, call, bodies))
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

// Serves calls from another worker's sandboxes to the ledgers this worker
// sequences.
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
            let (called, bodies): (Called, _) = entries::decode_message(&message)?;
            let (answer, bodies) = ledgers
                .call(from, called.ledger, called.call, bodies)
                .await?;
            Ok(entries::encode_message(&answer, &bodies)?)
        }
    })
    .await
}
