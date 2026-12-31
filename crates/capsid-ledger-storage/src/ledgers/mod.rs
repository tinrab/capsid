// The ledgers of one worker: the shards it keeps a replica of, each a segment
// log in `ledgers/SHARD-ID/` under the state root, and the sequencers it runs.
//
// The worker follows its routes. A route that makes it the sequencer at a
// new generation starts one, which claims the generation at the replicas,
// adopts and aligns the log, and is reported as settled; it takes calls
// once its route says the controller recorded that. One that finds
// acknowledged entries missing doesn't start, and is reported as stopped. A
// worker deletes a shard's directory when its routes no longer name the shard.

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
    NodeId, ProjectId, ShardId,
    fault::ReplicaFault,
    ledger::{Answer, Call, LedgerReport, ShardSettled, ShardStopped, Writer},
    private_network::{LedgerTerms, Routes, ShardRoute},
};
use capsid_quorum::{Peers, Pending, Sending, Slots, offload};
use capsid_segment_log::{
    Reply, Request, Routed, SegmentRoute, SegmentStore, Sequencer, Started, serve,
};
use tokio::{sync::Notify, time};

use crate::{clock, followed::FollowedLedgers, keys::LedgerKeys, sequencing::Sequencing};

// How long a sequencer that failed to start waits before it claims again.
const START_RETRY_DELAY: Duration = Duration::from_millis(200);

// How long one that is stopped waits before it looks whether the missing
// entries are back.
const STOPPED_RETRY_DELAY: Duration = Duration::from_secs(5);

const LOG_PREFIX: &str = "ledger/";

pub(crate) fn log_name(shard: ShardId) -> String {
    format!("{LOG_PREFIX}{shard}")
}

fn shard_of(log: &str) -> Result<ShardId> {
    log.strip_prefix(LOG_PREFIX)
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| Error::invalid(format!("{log} names no shard of a ledger")))
}

// A shard that this worker keeps, and the terms of its ledger.
#[derive(Debug, Clone)]
pub(crate) struct Kept {
    pub terms: Arc<LedgerTerms>,

    pub route: ShardRoute,
}

impl Kept {
    // What messages call it.
    pub(crate) fn label(&self) -> String {
        format!(
            "shard {} of ledger {}",
            self.route.number, self.terms.ledger
        )
    }

    fn is_sequenced_by(&self, node: NodeId) -> bool {
        self.route.sequencer == Some(node)
    }
}

#[derive(Default)]
struct State {
    node: Option<NodeId>,

    kept: BTreeMap<ShardId, Kept>,

    // The sequencer of each shard this worker sequences, once started.
    sequencing: BTreeMap<ShardId, Arc<Sequencing>>,

    // The generations a sequencer is starting at.
    starting: BTreeSet<(ShardId, u64)>,

    // Those of them that found entries missing.
    stopped: BTreeMap<ShardId, ShardStopped>,

    reports: Pending<LedgerReport>,
}

struct Inner {
    root: StateRoot,

    peers: Arc<dyn Peers<Request, Reply>>,

    keys: Arc<dyn LedgerKeys>,

    followed: FollowedLedgers,

    state: Mutex<State>,

    // The replicas open here. A sequencer keeps its own handle on its store.
    slots: Slots<ShardId, Arc<Mutex<SegmentStore>>>,

    claims: Arc<Notify>,
}

impl State {
    // What the newest routes say of `kept`'s shard, while worker `node` still
    // sequences it at the same generation.
    fn current(&self, node: NodeId, kept: &Kept) -> Option<&Kept> {
        self.kept.get(&kept.route.id).filter(|now| {
            now.route.generation == kept.route.generation && now.is_sequenced_by(node)
        })
    }
}

#[derive(Clone)]
pub struct Ledgers(Arc<Inner>);

// What came of a try to start a sequencer.
enum Tried {
    Serving(Arc<Sequencing>),

    Stopped(String),
}

// The peers of one shard's sequencer, through what the faults in its route do
// to the sends to some replicas. It holds the routes weakly, since they hold
// the sequencer.
struct FaultedPeers {
    peers: Arc<dyn Peers<Request, Reply>>,

    inner: Weak<Inner>,

    shard: ShardId,
}

impl FaultedPeers {
    // A partition wins over the delays it overlaps, whichever began first.
    fn fault(&self, node: NodeId) -> Option<ReplicaFault> {
        let inner = self.inner.upgrade()?;
        let state = lock(&inner.state);
        let now = clock::now();
        state
            .kept
            .get(&self.shard)?
            .route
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
    pub fn open(
        root: StateRoot,
        peers: Arc<dyn Peers<Request, Reply>>,
        keys: Arc<dyn LedgerKeys>,
    ) -> Result<Self> {
        Ok(Self(Arc::new(Inner {
            followed: FollowedLedgers::open(root.clone())?,
            root,
            peers,
            keys,
            state: Mutex::default(),
            slots: Slots::default(),
            claims: Arc::default(),
        })))
    }

    // The ledgers whose shards this worker knows, its own and others'.
    pub fn followed(&self) -> &FollowedLedgers {
        &self.0.followed
    }

    pub fn node(&self) -> Option<NodeId> {
        lock(&self.0.state).node
    }

    pub fn route_of(&self, shard: ShardId) -> Option<ShardRoute> {
        Some(self.kept(shard)?.route)
    }

    pub fn project_of(&self, shard: ShardId) -> Option<ProjectId> {
        Some(self.kept(shard)?.terms.project)
    }

    fn kept(&self, shard: ShardId) -> Option<Kept> {
        lock(&self.0.state).kept.get(&shard).cloned()
    }

    // Waits for a claim or a release that the leader should hear of at once.
    pub async fn claimed(&self) {
        self.0.claims.notified().await;
    }

    // Follows new routes: starts the sequencers this worker now runs, stops
    // those it no longer does, and deletes what it no longer keeps.
    pub fn route(&self, node: NodeId, routes: &Routes) -> Result<()> {
        let mut starts = Vec::new();
        let mut settled = Vec::new();
        let kept: BTreeSet<ShardId>;
        let left: BTreeMap<ShardId, Arc<Mutex<SegmentStore>>>;
        {
            let mut state = lock(&self.0.state);
            state.node = Some(node);
            state.kept = routes
                .ledgers
                .iter()
                .flat_map(|ledger| {
                    let terms = Arc::new(ledger.terms.clone());
                    ledger.shards.iter().map(move |route| {
                        let kept = Kept {
                            terms: Arc::clone(&terms),
                            route: route.clone(),
                        };
                        (route.id, kept)
                    })
                })
                .collect();
            let State {
                kept: current,
                sequencing,
                starting,
                stopped,
                ..
            } = &mut *state;
            stopped.retain(|shard, stopped| {
                current
                    .get(shard)
                    .is_some_and(|kept| kept.route.generation == stopped.generation)
            });
            sequencing.retain(|shard, running| {
                let kept = current.get(shard).filter(|kept| {
                    kept.is_sequenced_by(node) && kept.route.generation == running.generation()
                });
                if let Some(kept) = kept {
                    running.update(kept);
                    if kept.route.settled {
                        settled.push(Arc::clone(running));
                    }
                    true
                } else {
                    running.sequencer.stop();
                    false
                }
            });
            for (shard, kept) in &*current {
                if kept.is_sequenced_by(node)
                    && kept.route.replicas.contains(&node)
                    && !sequencing.contains_key(shard)
                    && starting.insert((*shard, kept.route.generation))
                {
                    starts.push(kept.clone());
                }
            }

            kept = current
                .iter()
                .filter(|(_, kept)| kept.route.keeps(node))
                .map(|(shard, _)| *shard)
                .collect();
            left = self
                .0
                .slots
                .keep(|shard| kept.contains(shard))
                .into_iter()
                .collect();
        }

        // Waits for each shard's store, so not under the lock of all of them.
        for sequencing in settled {
            sequencing.sequencer.settle();
        }

        if !routes.keep_unnamed {
            for (shard, directory) in
                capsid_host::named_entries::<ShardId>(&self.0.root.ledgers(), Entries::Skip)?
            {
                if !kept.contains(&shard) {
                    // The sequencer that just stopped may still be writing.
                    let _idle = left.get(&shard).map(|store| lock(store));
                    capsid_host::remove_tree(&directory)?;
                }
            }
        }

        for kept in starts {
            let ledgers = self.clone();
            tokio::spawn(async move { ledgers.start(node, kept).await });
        }
        Ok(())
    }

    // The store of a shard that this worker's routes say it keeps, opened with
    // its key from the leader on first use.
    async fn store(&self, shard: ShardId) -> Result<Arc<Mutex<SegmentStore>>> {
        let gone = || Error::conflict(format!("this worker no longer keeps ledger shard {shard}"));
        let slot = {
            let state = lock(&self.0.state);
            let kept = state
                .node
                .zip(state.kept.get(&shard))
                .is_some_and(|(node, kept)| kept.route.keeps(node));
            if !kept {
                return Err(gone());
            }

            self.0.slots.slot(shard)
        };
        if let Some(store) = slot.opened() {
            return Ok(store);
        }

        let cipher = LedgerCipher::create(&self.0.keys.key(shard).await?)?;
        let directory = self.0.root.ledger_shard(shard);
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
    async fn start(&self, node: NodeId, kept: Kept) {
        let what = format!(
            "sequencer of {} at generation {} did not start",
            kept.label(),
            kept.route.generation
        );
        let mut failures = Repeated::at(Level::Warning);
        while self.is_starting(node, &kept) {
            let (failure, delay) = match self.try_start(node, &kept).await {
                Ok(Tried::Serving(sequencing)) => return self.started(node, &kept, sequencing),
                Ok(Tried::Stopped(reason)) => {
                    self.stopped_at(&kept.route, &reason);
                    (reason, STOPPED_RETRY_DELAY)
                }
                Err(error) => (error.report().to_string(), START_RETRY_DELAY),
            };
            failures.update(&what, Some(failure));
            time::sleep(delay).await;
        }
    }

    // Whether the routes still ask for the sequencer that starts for `kept`.
    // The answer and `starting` change under one lock, so that a route which
    // comes back starts it again.
    fn is_starting(&self, node: NodeId, kept: &Kept) -> bool {
        let mut state = lock(&self.0.state);
        let current = state.current(node, kept).is_some();
        if !current {
            state
                .starting
                .remove(&(kept.route.id, kept.route.generation));
        }
        current
    }

    // Takes a sequencer that started for `kept`, unless the routes changed
    // while it did.
    fn started(&self, node: NodeId, kept: &Kept, sequencing: Arc<Sequencing>) {
        let ShardRoute { id, generation, .. } = kept.route;
        let mut state = lock(&self.0.state);
        state.starting.remove(&(id, generation));
        state.stopped.remove(&id);
        if let Some(current) = state.current(node, kept) {
            sequencing.update(current);
            state.sequencing.insert(id, sequencing);
        } else {
            sequencing.sequencer.stop();
        }
    }

    fn stopped_at(&self, route: &ShardRoute, reason: &str) {
        lock(&self.0.state).stopped.insert(
            route.id,
            ShardStopped {
                shard: route.id,
                generation: route.generation,
                reason: reason.to_owned(),
            },
        );
    }

    async fn try_start(&self, node: NodeId, kept: &Kept) -> Result<Tried> {
        let Kept { terms, route } = kept;
        let store = self.store(route.id).await?;
        let segment = SegmentRoute {
            log: log_name(route.id),
            generation: route.generation,
            sequencer: node,
            replicas: route.replicas.clone(),
            previous: route.previous.clone(),
            keep_snapshots: terms.keep_snapshots,
            reached: route.reached,
            reopen: route.reopen,
        };
        let peers = Arc::new(FaultedPeers {
            peers: Arc::clone(&self.0.peers),
            inner: Arc::downgrade(&self.0),
            shard: route.id,
        });
        let sequencer = match Sequencer::start(segment, node, store, peers).await? {
            Started::Serving(sequencer) => sequencer,
            Started::Damaged(reason) => return Ok(Tried::Stopped(reason)),
        };
        let claims = Arc::clone(&self.0.claims);
        let opened = Sequencing::open(sequencer.clone(), kept.clone(), claims, clock::now());
        match opened.await {
            Ok(sequencing) => Ok(Tried::Serving(Arc::new(sequencing))),
            Err(error) => {
                sequencer.stop();
                Err(error)
            }
        }
    }

    // Answers a request from the sequencer of a shard this worker keeps.
    pub async fn serve(&self, from: NodeId, request: Request) -> Result<Reply> {
        let shard = shard_of(request.log())?;
        let Some(route) = self.route_of(shard) else {
            return Ok(Reply::Stale { generation: 0 });
        };
        let node = self
            .node()
            .ok_or_else(|| Error::busy("the worker has no routes yet"))?;
        let Some(sequencer) = route.sequencer.filter(|_| route.keeps(node)) else {
            return Ok(Reply::Stale {
                generation: route.generation,
            });
        };

        let store = self.store(shard).await?;
        let routed = Routed {
            generation: route.generation,
            sequencer,
        };
        offload(move || serve(&mut lock(&store), routed, from, &request)).await?
    }

    // Answers a call to a shard this worker sequences, from worker `from`: this
    // one for its own sandboxes and the operator, or one whose sandboxes bind
    // the ledger.
    pub async fn call(
        &self,
        from: NodeId,
        shard: ShardId,
        call: Call,
        bodies: Vec<Vec<u8>>,
    ) -> Result<(Answer, Vec<Vec<u8>>)> {
        let node = self
            .node()
            .ok_or_else(|| Error::busy("the worker has no routes yet"))?;
        let Some(kept) = self.kept(shard).filter(|kept| kept.is_sequenced_by(node)) else {
            return Err(Error::busy(format!(
                "worker {node} does not sequence ledger shard {shard}"
            )));
        };
        let (label, Kept { terms, route }) = (kept.label(), kept);
        if from != node {
            if !terms.clients.contains(&from) {
                return Err(Error::denied(format!(
                    "no sandbox on worker {from} binds ledger {}",
                    terms.ledger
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
                "{label} is stopped until its missing entries are back, or `capsid ledger reopen` continues without them: {reason}"
            )));
        }

        let sequencing = lock(&self.0.state)
            .sequencing
            .get(&shard)
            .filter(|sequencing| sequencing.generation() == route.generation)
            .cloned();
        let Some(sequencing) = sequencing.filter(|_| route.settled) else {
            return Err(Error::busy(format!(
                "the sequencer of {label} at generation {} is starting",
                route.generation
            )));
        };
        sequencing.call(call, bodies, clock::now()).await
    }

    // The shards whose sequencer here started but whose route doesn't yet say
    // the controller recorded it.
    pub fn settled(&self) -> Vec<ShardSettled> {
        let state = lock(&self.0.state);
        state
            .sequencing
            .iter()
            .filter(|(shard, _)| {
                state
                    .kept
                    .get(shard)
                    .is_some_and(|kept| !kept.route.settled)
            })
            .map(|(shard, sequencing)| ShardSettled {
                shard: *shard,
                generation: sequencing.generation(),
                end: sequencing.sequencer.end(),
            })
            .collect()
    }

    // The shards whose sequencer here doesn't start, as far as their routes
    // don't say so yet.
    pub fn stopped(&self) -> Vec<ShardStopped> {
        let state = lock(&self.0.state);
        state
            .stopped
            .values()
            .filter(|stopped| {
                state
                    .kept
                    .get(&stopped.shard)
                    .is_some_and(|kept| kept.route.stopped.as_ref() != Some(&stopped.reason))
            })
            .cloned()
            .collect()
    }

    // The shards sequenced here that changed since the last report, as one
    // report with a new sequence number, or the last one again until the leader
    // takes it.
    pub fn report(&self) -> Option<LedgerReport> {
        let serving: Vec<Arc<Sequencing>> = {
            let state = lock(&self.0.state);
            if let Some(report) = state.reports.waiting() {
                return Some(report);
            }

            state
                .sequencing
                .iter()
                .filter(|(shard, _)| state.kept.get(shard).is_some_and(|kept| kept.route.settled))
                .map(|(_, sequencing)| Arc::clone(sequencing))
                .collect()
        };

        // Waits for each shard's store, so not under the lock of all of them.
        let shards: Vec<_> = serving
            .iter()
            .filter_map(|sequencing| sequencing.report())
            .collect();
        if shards.is_empty() {
            return None;
        }

        lock(&self.0.state)
            .reports
            .next(|sequence| Some(LedgerReport { sequence, shards }))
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
