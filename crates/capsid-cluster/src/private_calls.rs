use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use capsid_core::sync::lock;
use capsid_error::{Error, Result};
use capsid_guest_gateway::faults::CallFaults;
use capsid_model::{
    AttemptId,
    load::{Calls, Wakes},
};
use tokio::sync::watch;

use crate::{edge::Share, private_services::RouteTable};

// For one service or sandbox, and for all of them.
const MAX_WAITING: u32 = 32;

const MAX_WAITING_TOTAL: u32 = 256;

// The private calls that this worker carries, shared by the gateway of its
// callers, the ingress to its replicas, and what tells the leader of both.
#[derive(Clone, Default)]
pub(crate) struct CallCounter(Arc<Shared>);

#[derive(Default)]
struct Shared {
    calls: Mutex<Calls>,

    // Of the active ones, those that came through an edge.
    from_edges: Mutex<BTreeMap<AttemptId, u32>>,

    changed: watch::Sender<()>,

    routed: watch::Sender<()>,

    faults: CallFaults,
}

impl CallCounter {
    pub(crate) fn wait(&self, wakes: Wakes) -> Result<WaitingCall> {
        let mut calls = lock(&self.0.calls);
        let total: u32 = calls.waiting.values().sum();
        let waiting = calls.waiting.entry(wakes).or_default();
        if *waiting >= MAX_WAITING || total >= MAX_WAITING_TOTAL {
            return Err(Error::busy(
                "too many calls from this worker wait for a replica",
            ));
        }

        *waiting += 1;
        self.0.changed.send_replace(());
        Ok(WaitingCall {
            counter: self.clone(),
            wakes,
        })
    }

    // The route has its own limit on how many may wait.
    pub(crate) fn wait_at_edge(&self, wakes: Wakes) -> WaitingCall {
        *lock(&self.0.calls).waiting.entry(wakes).or_default() += 1;
        self.0.changed.send_replace(());
        WaitingCall {
            counter: self.clone(),
            wakes,
        }
    }

    pub(crate) fn open_from_edge(&self, attempt: AttemptId) -> OpenEdgeCall {
        let call = self.open(attempt);
        let mut counts = lock(&self.0.from_edges);
        let count = counts.entry(attempt).or_default();
        *count += 1;
        OpenEdgeCall {
            position: *count,
            call,
        }
    }

    pub(crate) fn open(&self, attempt: AttemptId) -> OpenCall {
        *lock(&self.0.calls).active.entry(attempt).or_default() += 1;
        OpenCall {
            counter: self.clone(),
            attempt,
        }
    }

    // Wakes when a call starts to wait, or an attempt has none left.
    pub(crate) fn watch(&self) -> watch::Receiver<()> {
        self.0.changed.subscribe()
    }

    pub(crate) fn faults(&self) -> &CallFaults {
        &self.0.faults
    }

    pub(crate) fn routes_changed(&self) {
        self.0.routed.send_replace(());
    }

    pub(crate) fn watch_routes(&self) -> watch::Receiver<()> {
        self.0.routed.subscribe()
    }

    // A call is counted before it looks for its route, so with the table read
    // first, none can slip between the two.
    pub(crate) fn report(&self, table: Option<&RouteTable>, share: &Share) -> Calls {
        let mut calls = lock(&self.0.calls).clone();
        let private = table
            .into_iter()
            .flat_map(|table| &table.routes.serves)
            .filter(|route| route.serves)
            .map(|route| route.backend.attempt);
        let exposed = share.ports.iter().map(|exposed| exposed.backend.attempt);
        for attempt in private.chain(exposed) {
            calls.active.entry(attempt).or_default();
        }
        calls
    }
}

pub(crate) struct WaitingCall {
    counter: CallCounter,

    wakes: Wakes,
}

impl Drop for WaitingCall {
    fn drop(&mut self) {
        release(&mut lock(&self.counter.0.calls).waiting, &self.wakes);
        self.counter.0.changed.send_replace(());
    }
}

pub(crate) struct OpenCall {
    counter: CallCounter,

    attempt: AttemptId,
}

impl Drop for OpenCall {
    fn drop(&mut self) {
        if release(&mut lock(&self.counter.0.calls).active, &self.attempt) {
            self.counter.0.changed.send_replace(());
        }
    }
}

pub(crate) struct OpenEdgeCall {
    position: u32,

    call: OpenCall,
}

impl OpenEdgeCall {
    // One for the first that is open at the replica.
    pub(crate) fn position(&self) -> u32 {
        self.position
    }
}

impl Drop for OpenEdgeCall {
    fn drop(&mut self) {
        let OpenCall { counter, attempt } = &self.call;
        release(&mut lock(&counter.0.from_edges), attempt);
    }
}

// True for the last one.
fn release<K: Ord>(counts: &mut BTreeMap<K, u32>, key: &K) -> bool {
    let Some(count) = counts.get_mut(key) else {
        return false;
    };
    *count -= 1;
    if *count > 0 {
        return false;
    }

    counts.remove(key);
    true
}
