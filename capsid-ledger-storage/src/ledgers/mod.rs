// The ledgers of one worker: the replicas it keeps, each a segment log in
// `ledgers/ID/` under the state root, and the sequencers it runs.
//
// The worker follows its routes. A route that makes it the sequencer at a
// new generation starts one, which claims the generation at the replicas,
// adopts and aligns the log, and is reported as settled; it takes calls
// once its route says the controller recorded that. A worker deletes a
// ledger's directory when its routes name the ledger as removed, or no
// longer name it as one the worker keeps.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use capsid_core::{IgnoreNotFound as _, diagnostic, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::LedgerCipher};
use capsid_model::{
    LedgerId, NodeId,
    fault::ReplicaFault,
    ledger::{Answer, Call, LedgerReport, LedgerSettled, Writer},
    private_network::{LedgerRoute, Routes},
    time::UnixMillis,
};
use capsid_segment_log::{
    Peers, Reply, Request, Routed, SegmentRoute, SegmentStore, Sending, Sequencer, serve,
};
use tokio::{sync, task, time};

use crate::{keys::LedgerKeys, sequencing::Sequencing};

// How long a sequencer that failed to start waits before it claims again.
const START_RETRY: Duration = Duration::from_millis(200);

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

    stores: BTreeMap<LedgerId, Arc<Mutex<SegmentStore>>>,

    // The sequencer of each ledger this worker sequences, once started.
    sequencing: BTreeMap<LedgerId, Arc<Sequencing>>,

    // The generations a sequencer is starting at.
    starting: BTreeSet<(LedgerId, u64)>,

    // The report the leader hasn't taken yet, sent again until it does.
    pending: Option<LedgerReport>,

    sequence: u64,
}

struct Inner {
    root: StateRoot,

    peers: Arc<dyn Peers>,

    keys: Arc<dyn LedgerKeys>,

    // Held while a store opens, so two first uses of a ledger don't both
    // recover its directory while one of them already appends.
    opening: sync::Mutex<()>,

    state: Mutex<State>,
}

#[derive(Clone)]
pub struct Ledgers(Arc<Inner>);

// The peers of one ledger's sequencer, through what the faults in its route do
// to the sends to some replicas. It holds the routes weakly, since they hold
// the sequencer.
struct FaultedPeers {
    peers: Arc<dyn Peers>,

    inner: Weak<Inner>,

    ledger: LedgerId,
}

impl FaultedPeers {
    fn fault(&self, node: NodeId) -> Option<ReplicaFault> {
        let inner = self.inner.upgrade()?;
        let state = lock(&inner.state);
        let now = UnixMillis::now();
        state
            .routes
            .get(&self.ledger)?
            .faults
            .iter()
            .find(|fault| fault.node == node && !fault.ends_at.reached_by(now))
            .cloned()
    }
}

impl Peers for FaultedPeers {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_> {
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
    pub fn new(root: StateRoot, peers: Arc<dyn Peers>, keys: Arc<dyn LedgerKeys>) -> Self {
        Self(Arc::new(Inner {
            root,
            peers,
            keys,
            opening: sync::Mutex::new(()),
            state: Mutex::new(State::default()),
        }))
    }

    pub fn node(&self) -> Option<NodeId> {
        lock(&self.0.state).node
    }

    pub fn route_of(&self, ledger: LedgerId) -> Option<LedgerRoute> {
        lock(&self.0.state).routes.get(&ledger).cloned()
    }

    // Follows new routes: starts the sequencers this worker now runs, stops
    // those it no longer does, and deletes what it no longer keeps.
    pub fn route(&self, node: NodeId, routes: &Routes) -> Result<()> {
        let mut starts = Vec::new();
        let kept: BTreeSet<LedgerId>;
        {
            let mut state = lock(&self.0.state);
            state.node = Some(node);
            state.routes = routes
                .ledgers
                .iter()
                .map(|route| (route.ledger, route.clone()))
                .collect();
            let State {
                routes: current,
                sequencing,
                starting,
                stores,
                ..
            } = &mut *state;
            sequencing.retain(|ledger, running| {
                let route = current.get(ledger).filter(|route| {
                    route.sequencer == node && route.generation == running.generation()
                });
                if let Some(route) = route {
                    running.update(route);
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
            stores.retain(|ledger, _| kept.contains(ledger));
        }

        for ledger in on_disk(&self.0.root)? {
            if !kept.contains(&ledger) {
                fs::remove_dir_all(self.0.root.ledger(ledger)).ignore_not_found()?;
            }
        }

        for route in starts {
            let ledgers = self.clone();
            tokio::spawn(async move { ledgers.start(node, route).await });
        }
        Ok(())
    }

    // The ledger's store, opened with its key from the leader on first use.
    async fn store(&self, ledger: LedgerId) -> Result<Arc<Mutex<SegmentStore>>> {
        if let Some(store) = lock(&self.0.state).stores.get(&ledger) {
            return Ok(Arc::clone(store));
        }

        let cipher = LedgerCipher::create(&self.0.keys.key(ledger).await?)?;
        let _opening = self.0.opening.lock().await;
        if let Some(store) = lock(&self.0.state).stores.get(&ledger) {
            return Ok(Arc::clone(store));
        }

        let directory = self.0.root.ledger(ledger);
        let opened = task::spawn_blocking(move || SegmentStore::open(&directory, cipher)).await??;
        let store = Arc::new(Mutex::new(opened));
        lock(&self.0.state)
            .stores
            .insert(ledger, Arc::clone(&store));
        Ok(store)
    }

    // Claims the route's generation and starts its sequencer, again after a
    // failure while the route stays current.
    async fn start(&self, node: NodeId, route: LedgerRoute) {
        let key = (route.ledger, route.generation);
        let mut logged = String::new();
        loop {
            let current = self
                .route_of(route.ledger)
                .is_some_and(|now| now.generation == route.generation && now.sequencer == node);
            if !current {
                break;
            }

            match self.try_start(node, &route).await {
                Ok(sequencing) => {
                    lock(&self.0.state)
                        .sequencing
                        .insert(route.ledger, Arc::new(sequencing));
                    break;
                }
                Err(error) => {
                    let text = error.to_string();
                    if text != logged {
                        diagnostic::warning!(
                            "sequencer of ledger {} at generation {} did not start: {text}",
                            route.ledger,
                            route.generation
                        );
                        logged = text;
                    }

                    time::sleep(START_RETRY).await;
                }
            }
        }

        lock(&self.0.state).starting.remove(&key);
    }

    async fn try_start(&self, node: NodeId, route: &LedgerRoute) -> Result<Sequencing> {
        let store = self.store(route.ledger).await?;
        let segment = SegmentRoute {
            log: log_name(route.ledger),
            generation: route.generation,
            sequencer: route.sequencer,
            replicas: route.replicas.clone(),
            previous: route.previous.clone(),
            keep_snapshots: route.keep_snapshots,
        };
        let peers = Arc::new(FaultedPeers {
            peers: Arc::clone(&self.0.peers),
            inner: Arc::downgrade(&self.0),
            ledger: route.ledger,
        });
        let (sequencer, end) = Sequencer::start(segment, node, store, peers).await?;
        let current = self.route_of(route.ledger).unwrap_or_else(|| route.clone());
        match Sequencing::open(
            route.ledger,
            sequencer.clone(),
            end,
            current,
            UnixMillis::now(),
        )
        .await
        {
            Ok(sequencing) => Ok(sequencing),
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
        task::spawn_blocking(move || serve(&mut lock(&store), routed, from, &request)).await?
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
        let route = self.route_of(ledger).ok_or_else(|| {
            Error::busy(format!("worker {node} has no route for ledger {ledger}"))
        })?;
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
        sequencing.call(call, bodies).await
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
                end: sequencing.end,
            })
            .collect()
    }

    // Where the ledgers sequenced here stand, as one report with a new
    // sequence number, or the last one again until the leader takes it.
    pub fn report(&self) -> Option<LedgerReport> {
        let mut state = lock(&self.0.state);
        if let Some(pending) = &state.pending {
            return Some(pending.clone());
        }

        if state.sequencing.is_empty() {
            return None;
        }

        state.sequence += 1;
        let report = LedgerReport {
            sequence: state.sequence,
            ledgers: state
                .sequencing
                .values()
                .map(|sequencing| sequencing.report())
                .collect(),
        };
        state.pending = Some(report.clone());
        Some(report)
    }

    pub fn reported(&self, sequence: u64) {
        let mut state = lock(&self.0.state);
        if state
            .pending
            .as_ref()
            .is_some_and(|pending| pending.sequence == sequence)
        {
            state.pending = None;
        }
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
        Call::Read { .. } | Call::Tail { .. } | Call::GetSnapshot { .. } | Call::Snapshots => None,
    }
}

// The ledgers that have a directory here.
fn on_disk(root: &StateRoot) -> Result<Vec<LedgerId>> {
    let Some(entries) = fs::read_dir(root.ledgers()).ignore_not_found()? else {
        return Ok(Vec::new());
    };
    let mut ledgers = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        match name.to_str().and_then(|name| name.parse().ok()) {
            Some(ledger) => ledgers.push(ledger),
            None => diagnostic::warning!(
                "{} holds an unknown entry {name:?}",
                root.ledgers().display()
            ),
        }
    }
    Ok(ledgers)
}

#[cfg(test)]
mod tests;
