// Ledgers between workers: the segment log's requests from a sequencer to
// the workers that keep its replicas (`SEGMENT_ALPN`), and calls from a
// worker whose sandboxes bind a ledger to its sequencer (`LEDGER_ALPN`). Each
// rides one long-lived connection per peer from `PeerConnections`.

use std::sync::Arc;

use capsid_client::Stream;
use capsid_cluster_protocol::{LEDGER_ALPN, SEGMENT_ALPN};
use capsid_core::units::MIB;
use capsid_error::{Error, Result};
use capsid_guest_gateway::ledgers::{Calling, LedgerCalls};
use capsid_host::StateRoot;
use capsid_ledger_storage::Ledgers;
use capsid_membership::load_membership;
use capsid_model::{
    LedgerId, NodeId,
    cluster::Role,
    ledger::{Answer, Call},
};
use capsid_protocol::entries;
use capsid_segment_log::{Peers, Reply, Request, Sending};
use serde::{Deserialize, Serialize};
use tokio_rustls::server;

use crate::{
    peer_connections::{self, Connector, PeerConnections},
    private_services,
};

// The longest message either protocol carries: a page of entries or a part
// of a snapshot, and its framing.
const MAX_MESSAGE: u64 = 8 * MIB;

// A call to a ledger's sequencer, as one worker sends it to another.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Called {
    ledger: LedgerId,

    call: Call,
}

fn connector(root: StateRoot, alpn: &'static [u8]) -> Connector {
    Arc::new(move |node| {
        let root = root.clone();
        Box::pin(async move {
            let stream = private_services::connect_peer(&root, node, alpn).await?;
            Ok(Box::new(stream) as Box<dyn Stream>)
        })
    })
}

// The way from this worker's sequencers to the replicas on other workers.
pub(crate) struct SegmentPeers {
    pool: PeerConnections,
}

impl SegmentPeers {
    pub(crate) fn new(root: StateRoot) -> Self {
        Self {
            pool: PeerConnections::new(connector(root, SEGMENT_ALPN), MAX_MESSAGE),
        }
    }
}

impl Peers for SegmentPeers {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_> {
        Box::pin(async move {
            let reply = self.pool.request(node, request.encode()?).await?;
            Reply::decode(&reply)
        })
    }
}

// The way from this worker's sandboxes to the sequencers of the ledgers they
// bind: this worker's own, or another's over `LEDGER_ALPN`.
pub(crate) struct LedgerClient {
    ledgers: Ledgers,

    pool: PeerConnections,
}

impl LedgerClient {
    pub(crate) fn new(root: StateRoot, ledgers: Ledgers) -> Self {
        Self {
            ledgers,
            pool: PeerConnections::new(connector(root, LEDGER_ALPN), MAX_MESSAGE),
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

        let message = entries::encode_message(&Called { ledger, call }, &bodies)?;
        let reply = self.pool.request(route.sequencer, message).await?;
        Ok(entries::decode_message(&reply)?)
    }
}

impl LedgerCalls for LedgerClient {
    fn call(&self, ledger: LedgerId, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(self.send(ledger, call, bodies))
    }
}

// The worker that sent a connection, from its certificate.
fn peer<T>(root: &StateRoot, stream: &server::TlsStream<T>) -> Result<NodeId> {
    let member = load_membership(root, Role::Worker)?;
    let certificate = stream
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|certificates| certificates.first())
        .ok_or_else(|| Error::denied("a ledger connection needs a worker certificate"))?;
    Ok(capsid_identity::member_node(
        member.cluster.id,
        Role::Worker,
        certificate.as_ref(),
    )?)
}

// Serves a sequencer's requests to this worker's replicas.
pub(crate) async fn incoming_segment<T>(
    root: StateRoot,
    ledgers: Ledgers,
    stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let from = peer(&root, &stream)?;
    peer_connections::serve(stream, MAX_MESSAGE, move |message| {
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
    root: StateRoot,
    ledgers: Ledgers,
    stream: server::TlsStream<T>,
) -> Result<()>
where
    T: Stream + 'static,
{
    let from = peer(&root, &stream)?;
    peer_connections::serve(stream, MAX_MESSAGE, move |message| {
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
