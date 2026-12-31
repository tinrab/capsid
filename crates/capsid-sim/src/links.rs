// The ways between the simulated workers, which share a process: a message is
// a call of the other worker's ledgers.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use capsid_durable_storage as durables;
use capsid_error::{Error, Result};
use capsid_guest_gateway::{
    blobs::{HolderRequest, Holders, Stepping},
    durables::{Opening, Owners},
    ledgers::{Calling, LedgerCalls},
};
use capsid_ledger_storage::Ledgers;
use capsid_model::{
    LedgerId, NodeId,
    durable::{ObjectCall, SandboxCall},
    ledger::Call,
    private_network::Endpoint,
};
use capsid_quorum::{Peers, Sending};
use capsid_segment_log::{Reply, Request};

#[derive(Clone, Default)]
pub(crate) struct Links(Arc<Mutex<BTreeMap<NodeId, Ledgers>>>);

impl Links {
    pub(crate) fn from(&self, node: NodeId) -> Link {
        Link {
            from: node,
            links: self.clone(),
        }
    }

    pub(crate) fn add(&self, node: NodeId, ledgers: Ledgers) {
        lock(&self.0).insert(node, ledgers);
    }

    fn find(&self, node: NodeId) -> Result<Ledgers> {
        lock(&self.0)
            .get(&node)
            .cloned()
            .ok_or_else(|| Error::busy(format!("worker {node} doesn't answer")))
    }
}

// The way from one worker to the others.
#[derive(Clone)]
pub(crate) struct Link {
    from: NodeId,

    links: Links,
}

impl Peers<Request, Reply> for Link {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move { self.links.find(node)?.serve(self.from, request).await })
    }
}

impl LedgerCalls for Link {
    fn call(&self, ledger: LedgerId, shard: u32, call: Call, bodies: Vec<Vec<u8>>) -> Calling<'_> {
        Box::pin(async move {
            let ledgers = self.links.find(self.from)?;
            let (shard, sequencer) = ledgers.followed().sequencer(ledger, shard).await?;
            let sequencer = self.links.find(sequencer)?;
            sequencer.call(self.from, shard, call, bodies).await
        })
    }
}

fn unsupported(what: &str) -> Error {
    Error::unsupported(format!("the simulator has no {what}"))
}

impl Peers<durables::Message, durables::Reply> for Link {
    fn send(&self, _node: NodeId, _message: durables::Message) -> Sending<'_, durables::Reply> {
        Box::pin(async { Err(unsupported("durables")) })
    }
}

impl Owners for Link {
    fn open(&self, _owner: Endpoint, _call: ObjectCall) -> Opening<'_> {
        Box::pin(async { Err(unsupported("durables")) })
    }

    fn open_sandbox(&self, _node: NodeId, _call: SandboxCall) -> Opening<'_> {
        Box::pin(async { Err(unsupported("durables")) })
    }
}

impl Holders for Link {
    fn step(&self, _holder: NodeId, _request: HolderRequest) -> Stepping<'_> {
        Box::pin(async { Err(unsupported("bytes of buckets")) })
    }
}
