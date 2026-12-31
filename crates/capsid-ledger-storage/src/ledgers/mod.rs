// The ledgers of one worker: the replicas it keeps, each a segment log in
// `ledgers/ID/` under the state root, and the sequencers it runs.
//
// The worker follows its routes. A route that makes it the sequencer at a
// new generation starts one, which claims the generation at the replicas,
// adopts and aligns the log, and is reported as settled; it takes calls
// once its route says the controller recorded that. One that finds
// acknowledged entries missing doesn't start, and is reported as stopped. A
// worker deletes a ledger's directory when its routes name the ledger as
// removed, or no longer name it as one the worker keeps.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, Repeated},
    sync::lock,
};
use capsid_error::{Error, Result};
use capsid_host::{Entries, StateRoot, secret::LedgerCipher};
use capsid_model::{
    LedgerId, NodeId,
    fault::ReplicaFault,
    ledger::{Answer, Call, LedgerReport, LedgerSettled, LedgerStopped, Writer},
    private_network::{LedgerRoute, Routes},
};
use capsid_quorum::{Peers, Pending, Sending, Slots, offload};
use capsid_segment_log::{
    Reply, Request, Routed, SegmentRoute, SegmentStore, Sequencer, Started, serve,
};
use tokio::time;

use crate::{clock, keys::LedgerKeys, sequencing::Sequencing};

// How long a sequencer that failed to start waits before it claims again.
const START_RETRY_DELAY: Duration = Duration::from_millis(200);

// How long one that is stopped waits before it looks whether the missing
// entries are back.
const STOPPED_RETRY_DELAY: Duration = Duration::from_secs(5);

const LOG_PREFIX: &str = "ledger/";

pub(crate) fn log_name(ledger: LedgerId) -> String {
    format!("{LOG_PREFIX}{ledger}")
}

fn ledger_of(log: &str) -> Result<LedgerId> {
    log.strip_prefix(LOG_PREFIX)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| Error::invalid(format!("{log} names no ledger")))
}

#[derive(Default)]
struct State {
    node: Option<NodeId>,

    routes: BTreeMap<LedgerId, LedgerRoute>,

    // The ledgers that its sandboxes bind and nobody has any more.
    lost: BTreeSet<LedgerId>,

    // The sequencer of each ledger this worker sequences, once started.
    sequencing: BTreeMap<LedgerId, Arc<Sequencing>>,

    // The generations a sequencer is starting at.
    starting: BTreeSet<(LedgerId, u64)>,

    // Those of them that found entries missing.
    stopped: BTreeMap<LedgerId, LedgerStopped>,

    reports: Pending<LedgerReport>,
}

struct Inner {
    root: StateRoot,

    peers: Arc<dyn Peers<Request, Reply>>,

    keys: Arc<dyn LedgerKeys>,

    state: Mutex<State>,

    // The replicas open here. A sequencer keeps its own handle on its store.
    slots: Slots<LedgerId, Arc<Mutex<SegmentStore>>>,
}

impl State {
    // The newest route of `route`'s ledger, while worker `node` still
    // sequences it at the same generation.
    fn current(&self, node: NodeId, route: &LedgerRoute) -> Option<&LedgerRoute> {
        self.routes
            .get(&route.ledger)
            .filter(|now| now.generation == route.generation && now.sequencer == node)
    }
}

#[derive(Clone)]
pub struct Ledgers(Arc<Inner>);

// What came of a try to start a sequencer.
enum Tried {
    Serving(Arc<Sequencing>),

    Stopped(String),
}

// The peers of one ledger's sequencer, through what the faults in its route do
// to the sends to some replicas. It holds the routes weakly, since they hold
// the sequencer.
struct FaultedPeers {
    peers: Arc<dyn Peers<Request, Reply>>,

    inner: Weak<Inner>,

    ledger: LedgerId,
}

impl FaultedPeers {
    // A partition wins over the delays it overlaps, whichever began first.
    fn fault(&self, node: NodeId) -> Option<ReplicaFault> {
        let inner = self.inner.upgrade()?;
        let state = lock(&inner.state);
        let now = clock::now();
        state
            .routes
            .get(&self.ledger)?
            .faults
            .iter()
            .filter(|fault| fault.node == node && !fault.ends_at.reached_by(now))
            .min_by_key(|fault| fault.delay_ms.is_some())
            .cloned()
    }
}

impl Peers<Request, Reply> for FaultedPeers {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        let fault = self.fault(node);
        Box::pin(async move {
            match fault.map(|fault| fault.delay_ms) {
                Some(None) => Err(Error::busy("a fault keeps the sequencer from the replica")),
                Some(Some(ms)) => {
                    time::sleep(Duration::from_millis(ms.into())).await;
                    self.peers.send(node, request).await
                }
                None => self.peers.send(node, request).await,
            }
        })
    }
}

impl Ledgers {
    pub fn new(
        root: StateRoot,
        peers: Arc<dyn Peers<Request, Reply>>,
        keys: Arc<dyn LedgerKeys>,
    ) -> Self {
        Self(Arc::new(Inner {
            root,
            peers,
            keys,
            state: Mutex::default(),
            slots: Slots::default(),
        }))
    }

    pub fn node(&self) -> Option<NodeId> {
        lock(&self.0.state).node
    }

    // The route for a call to a ledger.
    pub fn find_route(&self, ledger: LedgerId) -> Result<LedgerRoute> {
        let state = lock(&self.0.state);
        if let Some(route) = state.routes.get(&ledger) {
            return Ok(route.clone());
        }

        if state.lost.contains(&ledger) {
            return Err(Error::conflict(format!(
                "ledger {ledger} is lost: every worker that kept its entries is gone"
            )));
        }
        Err(Error::busy(format!(
            "this worker has no route for ledger {ledger} yet"
        )))
    }

    pub fn route_of(&self, ledger: LedgerId) -> Option<LedgerRoute> {
        lock(&self.0.state).routes.get(&ledger).cloned()
    }

    // Follows new routes: starts the sequencers this worker now runs, stops
    // those it no longer does, and deletes what it no longer keeps.
    pub fn route(&self, node: NodeId, routes: &Routes) -> Result<()> {
        let mut starts = Vec::new();
        let mut settled = Vec::new();
        let kept: BTreeSet<LedgerId>;
        let left: BTreeMap<LedgerId, Arc<Mutex<SegmentStore>>>;
        {
            let mut state = lock(&self.0.state);
            state.node = Some(node);
            state.routes = routes
                .ledgers
                .iter()
                .map(|route| (route.ledger, route.clone()))
                .collect();
            state.lost = routes.lost_ledgers.iter().copied().collect();
            let State {
                routes: current,
                sequencing,
                starting,
                stopped,
                ..
            } = &mut *state;
            stopped.retain(|ledger, stopped| {
                current
                    .get(ledger)
                    .is_some_and(|route| route.generation == stopped.generation)
            });
            sequencing.retain(|ledger, running| {
                let route = current.get(ledger).filter(|route| {
                    route.sequencer == node && route.generation == running.generation()
                });
                if let Some(route) = route {
                    running.update(route);
                    if route.settled {
                        settled.push(Arc::clone(running));
                    }
                    true
                } else {
                    running.sequencer.stop();
                    false
                }
            });
            for route in current.values() {
                if route.sequencer == node
                    && route.replicas.contains(&node)
                    && !sequencing.contains_key(&route.ledger)
                    && starting.insert((route.ledger, route.generation))
                {
                    starts.push(route.clone());
                }
            }

            kept = current
                .values()
                .filter(|route| route.keeps(node))
                .map(|route| route.ledger)
                .chain(routes.held_ledgers.iter().copied())
                .collect();
            left = self
                .0
                .slots
                .keep(|ledger| kept.contains(ledger))
                .into_iter()
                .collect();
        }

        // Waits for each ledger's store, so not under the lock of all of them.
        for sequencing in settled {
            sequencing.sequencer.settle();
        }

        if !routes.keep_unnamed {
            for (ledger, directory) in
                capsid_host::named_entries::<LedgerId>(&self.0.root.ledgers(), Entries::Skip)?
            {
                if !kept.contains(&ledger) {
                    // The sequencer that just stopped may still be writing.
                    let _idle = left.get(&ledger).map(|store| lock(store));
                    capsid_host::remove_tree(&directory)?;
                }
            }
        }

        for route in starts {
            let ledgers = self.clone();
            tokio::spawn(async move { ledgers.start(node, route).await });
        }
        Ok(())
    }

    // The store of a ledger that this worker's routes say it keeps, opened
    // with its key from the leader on first use.
    async fn store(&self, ledger: LedgerId) -> Result<Arc<Mutex<SegmentStore>>> {
        let gone = || Error::conflict(format!("this worker no longer keeps ledger {ledger}"));
        let slot = {
            let state = lock(&self.0.state);
            let kept = state
                .node
                .zip(state.routes.get(&ledger))
                .is_some_and(|(node, route)| route.keeps(node));
            if !kept {
                return Err(gone());
            }

            self.0.slots.slot(ledger)
        };
        if let Some(store) = slot.opened() {
            return Ok(store);
        }

        let cipher = LedgerCipher::create(&self.0.keys.key(ledger).await?)?;
        let directory = self.0.root.ledger(ledger);
        let store = offload(move || {
            slot.with(
                || {
                    let store = SegmentStore::open(&directory, cipher)?;
                    Ok(Arc::new(Mutex::new(store)))
                },
                |store| Ok(Arc::clone(store)),
            )
        })
        .await??;
        store.ok_or_else(gone)
    }

    // Claims the route's generation and starts its sequencer, again after a
    // failure while the route stays current.
    async fn start(&self, node: NodeId, route: LedgerRoute) {
        let what = format!(
            "sequencer of ledger {} at generation {} did not start",
            route.ledger, route.generation
        );
        let mut failures = Repeated::at(Level::Warning);
        while self.is_starting(node, &route) {
            let (failure, delay) = match self.try_start(node, &route).await {
                Ok(Tried::Serving(sequencing)) => return self.started(node, &route, sequencing),
                Ok(Tried::Stopped(reason)) => {
                    self.stopped_at(&route, &reason);
                    (reason, STOPPED_RETRY_DELAY)
                }
                Err(error) => (error.report().to_string(), START_RETRY_DELAY),
            };
            failures.update(&what, Some(failure));
            time::sleep(delay).await;
        }
    }

    // Whether the routes still ask for the sequencer that starts for `route`.
    // The answer and `starting` change under one lock, so that a route which
    // comes back starts it again.
    fn is_starting(&self, node: NodeId, route: &LedgerRoute) -> bool {
        let mut state = lock(&self.0.state);
        let current = state.current(node, route).is_some();
        if !current {
            state.starting.remove(&(route.ledger, route.generation));
        }
        current
    }

    // Takes a sequencer that started for `route`, unless the routes changed
    // while it did.
    fn started(&self, node: NodeId, route: &LedgerRoute, sequencing: Arc<Sequencing>) {
        let mut state = lock(&self.0.state);
        state.starting.remove(&(route.ledger, route.generation));
        state.stopped.remove(&route.ledger);
        if let Some(current) = state.current(node, route) {
            sequencing.update(current);
            state.sequencing.insert(route.ledger, sequencing);
        } else {
            sequencing.sequencer.stop();
        }
    }

    fn stopped_at(&self, route: &LedgerRoute, reason: &str) {
        lock(&self.0.state).stopped.insert(
            route.ledger,
            LedgerStopped {
                ledger: route.ledger,
                generation: route.generation,
                reason: reason.to_owned(),
            },
        );
    }

    async fn try_start(&self, node: NodeId, route: &LedgerRoute) -> Result<Tried> {
        let store = self.store(route.ledger).await?;
        let segment = SegmentRoute {
            log: log_name(route.ledger),
            generation: route.generation,
            sequencer: route.sequencer,
            replicas: route.replicas.clone(),
            previous: route.previous.clone(),
            keep_snapshots: route.keep_snapshots,
            reached: route.reached,
            reopen: route.reopen,
        };
        let peers = Arc::new(FaultedPeers {
            peers: Arc::clone(&self.0.peers),
            inner: Arc::downgrade(&self.0),
            ledger: route.ledger,
        });
        let sequencer = match Sequencer::start(segment, node, store, peers).await? {
            Started::Serving(sequencer) => sequencer,
            Started::Damaged(reason) => return Ok(Tried::Stopped(reason)),
        };
        match Sequencing::open(sequencer.clone(), route.clone(), clock::now()).await {
            Ok(sequencing) => Ok(Tried::Serving(Arc::new(sequencing))),
            Err(error) => {
                sequencer.stop();
                Err(error)
            }
        }
    }

    // Answers a request from the sequencer of a ledger this worker keeps.
    pub async fn serve(&self, from: NodeId, request: Request) -> Result<Reply> {
        let ledger = ledger_of(request.log())?;
        let Some(route) = self.route_of(ledger) else {
            return Ok(Reply::Stale { generation: 0 });
        };
        let node = self
            .node()
            .ok_or_else(|| Error::busy("the worker has no routes yet"))?;
        if !route.keeps(node) {
            return Ok(Reply::Stale {
                generation: route.generation,
            });
        }

        let store = self.store(ledger).await?;
        let routed = Routed {
            generation: route.generation,
            sequencer: route.sequencer,
        };
        offload(move || serve(&mut lock(&store), routed, from, &request)).await?
    }

    // Answers a call to a ledger this worker sequences, from worker `from`:
    // this one for its own sandboxes and the operator, or one whose sandboxes
    // bind the ledger.
    pub async fn call(
        &self,
        from: NodeId,
        ledger: LedgerId,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let node = self
            .node()
            .ok_or_else(|| Error::busy("the worker has no routes yet"))?;
        let route = self.find_route(ledger)?;
        if route.sequencer != node {
            return Err(Error::busy(format!(
                "ledger {ledger} is sequenced by worker {}",
                route.sequencer
            )));
        }

        if from != node {
            if !route.clients.contains(&from) {
                return Err(Error::denied(format!(
                    "no sandbox on worker {from} binds ledger {ledger}"
                )));
            }

            if writer(&call) == Some(Writer::Operator) {
                return Err(Error::denied(
                    "another worker may not write as the operator",
                ));
            }
        }

        if let Some(reason) = &route.stopped {
            return Err(Error::busy(format!(
                "ledger {ledger} is stopped until its missing entries are back, or `capsid ledger reopen` continues without them: {reason}"
            )));
        }

        let sequencing = lock(&self.0.state)
            .sequencing
            .get(&ledger)
            .filter(|sequencing| sequencing.generation() == route.generation)
            .cloned();
        let Some(sequencing) = sequencing.filter(|_| route.settled) else {
            return Err(Error::busy(format!(
                "the sequencer of ledger {ledger} at generation {} is starting",
                route.generation
            )));
        };
        sequencing.call(call, bodies, clock::now()).await
    }

    // The ledgers whose sequencer here started but whose route doesn't yet
    // say the controller recorded it.
    pub fn settled(&self) -> Vec<LedgerSettled> {
        let state = lock(&self.0.state);
        state
            .sequencing
            .values()
            .filter(|sequencing| {
                state
                    .routes
                    .get(&sequencing.ledger)
                    .is_some_and(|route| !route.settled)
            })
            .map(|sequencing| LedgerSettled {
                ledger: sequencing.ledger,
                generation: sequencing.generation(),
                end: sequencing.sequencer.end(),
            })
            .collect()
    }

    // The ledgers whose sequencer here doesn't start, as far as their routes
    // don't say so yet.
    pub fn stopped(&self) -> Vec<LedgerStopped> {
        let state = lock(&self.0.state);
        state
            .stopped
            .values()
            .filter(|stopped| {
                state
                    .routes
                    .get(&stopped.ledger)
                    .is_some_and(|route| route.stopped.as_ref() != Some(&stopped.reason))
            })
            .cloned()
            .collect()
    }

    // Where the ledgers sequenced here stand, as one report with a new
    // sequence number, or the last one again until the leader takes it.
    pub fn report(&self) -> Option<LedgerReport> {
        let serving: Vec<Arc<Sequencing>> = {
            let state = lock(&self.0.state);
            if let Some(report) = state.reports.waiting() {
                return Some(report);
            }

            state
                .sequencing
                .values()
                .filter(|sequencing| {
                    state
                        .routes
                        .get(&sequencing.ledger)
                        .is_some_and(|route| route.settled)
                })
                .cloned()
                .collect()
        };
        if serving.is_empty() {
            return None;
        }

        // Waits for each ledger's store, so not under the lock of all of them.
        let ledgers = serving
            .iter()
            .map(|sequencing| sequencing.report())
            .collect();
        lock(&self.0.state)
            .reports
            .next(|sequence| Some(LedgerReport { sequence, ledgers }))
    }

    pub fn reported(&self, sequence: u64) {
        lock(&self.0.state).reports.taken(sequence);
    }
}

fn writer(call: &Call) -> Option<Writer> {
    match call {
        Call::Append { writer, .. }
        | Call::Claim { writer, .. }
        | Call::Release { writer, .. }
        | Call::PutSnapshot { writer, .. }
        | Call::Trim { writer, .. } => Some(*writer),
        Call::ImportSnapshot { .. } | Call::ImportEntries { .. } | Call::FinishImport { .. } => {
            Some(Writer::Operator)
        }
        Call::Read { .. } | Call::Tail | Call::GetSnapshot { .. } | Call::Snapshots => None,
    }
}

#[cfg(test)]
mod tests;
