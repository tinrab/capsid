// How a log is kept on several workers, and why an acknowledged entry
// survives the loss of its sequencer's worker.
//
// - Generations. The controller gives each log a generation, a sequencer,
//   and up to three replicas, the sequencer's worker first, and raises the
//   generation on every change of either. Until the new sequencer has
//   aligned the new replicas, the route also names the replicas before the
//   change, `previous`. A replica takes a request only at the generation its
//   own routes name, from that generation's sequencer, and never at an
//   older one than it accepted.
// - Appends. The sequencer numbers entries from the last index on, writes
//   them to its own replica, and sends them to the others in order, each
//   with the position of the entry before it (`prev`). An entry is
//   acknowledged once a majority of the replicas (1 of 1, 2 of 2, 2 of 3)
//   has fsynced it. The commit index rides on the next append, or on an
//   empty one after `COMMIT_INTERVAL`.
// - Log generations. Each replica records the generation whose sequencer
//   last made its log a prefix of that sequencer's own: an append at the
//   replica's log generation must follow its last entry; one at a newer
//   generation must match the entry at `prev`, cuts everything after it,
//   and gives the replica the new log generation once it holds the log the
//   generation adopted through its end. A partial copy keeps the old one.
// - Claims. Before it serves, a new sequencer claims its generation at a
//   majority of the replicas and of `previous`, which raises each one's
//   accepted generation, so the old sequencer can never again reach a
//   majority. It adopts the log with the greatest (log generation, last
//   index), copies what it lacks of it, and aligns a majority of the new
//   replicas to it, from each one's commit index. The whole adopted log is
//   then committed; nothing is before that, since a replica that holds only
//   part of it keeps its old log generation, which a later claim may pass
//   over.
// - Why nothing acknowledged is lost. An entry acknowledged at generation g
//   is on a majority of g's replicas, all at log generation g. A later claim
//   reaches a majority of the same replicas, or of `previous` while a change
//   is unsettled, so it finds a log of log generation g or newer that holds
//   the entry, and every newer log generation was given only to replicas
//   holding a whole adopted log that held it. Comparing the generation of
//   the last entry instead lets a claim adopt a suffix an older generation
//   left over one a later generation served; the highest index alone adopts
//   a longer unacknowledged suffix over an acknowledged one. The simulation
//   in `tests.rs` fails under both.
// - Snapshots and trims. A snapshot is an application's bytes at a
//   committed index; the sequencer sends it to every replica in parts, and a
//   replica whose log doesn't reach it starts its log after it. A replica
//   trims only up to its own snapshot.

use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use capsid_core::{ErrorReport as _, len_u64, retry::Backoff, sync::lock};
use capsid_error::{Error, Result};
use capsid_host::with_deadline;
use capsid_model::NodeId;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, mpsc, watch},
    task::{self, AbortHandle},
    time::{self, Instant},
};

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    protocol::{Claimed, MAX_MESSAGE_DATA_BYTES, Reply, Request},
    replica::{self, Routed},
    store::{Entry, Position, SegmentStore, SnapshotMeta},
};

// How long one request to a replica may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

// How long a claim that has its majorities still waits for the other
// replicas' answers, which may hold a longer log, before a lost worker's
// timeout.
const CLAIM_GRACE: Duration = Duration::from_millis(250);

// How long a new sequencer may take to align a majority to the log it
// adopted.
const ALIGN_TIMEOUT: Duration = Duration::from_secs(30);

// How long a majority may take to hold the snapshot that starts a log.
const SEED_TIMEOUT: Duration = Duration::from_mins(2);

// How long a replicator waits for new entries before it sends the commit
// index alone.
const COMMIT_INTERVAL: Duration = Duration::from_millis(50);

// How long a replicator waits after a failed request, at first and at most.
const RETRY_DELAY: Duration = Duration::from_millis(200);

const MAX_RETRY_DELAY: Duration = Duration::from_secs(2);

pub type Sending<'a> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;

// The way from a sequencer to the other workers that keep its log.
pub trait Peers: Send + Sync {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_>;
}

pub(crate) fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

// The replicas that must hold an entry before it is acknowledged.
fn acknowledging(replicas: usize) -> usize {
    #[cfg(test)]
    if mutated(Mutation::AckOne) {
        return 1;
    }
    majority(replicas)
}

// A log's generation as the controller assigned it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentRoute {
    pub log: String,

    pub generation: u64,

    pub sequencer: NodeId,

    pub replicas: Vec<NodeId>,

    pub previous: Vec<NodeId>,

    // The snapshots each replica keeps.
    pub keep_snapshots: u16,
}

impl SegmentRoute {
    pub fn routed(&self) -> Routed {
        Routed {
            generation: self.generation,
            sequencer: self.sequencer,
        }
    }
}

// The claim of a generation: each replica's answer, and the log to adopt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ClaimRound {
    pub(crate) answers: BTreeMap<NodeId, Claimed>,

    pub(crate) refused: Option<u64>,

    // Why each replica that didn't answer failed, for the error.
    pub(crate) missed: BTreeMap<NodeId, String>,
}

impl ClaimRound {
    // The replica whose log to adopt: the greatest (log generation, last
    // index), this worker's on a tie. Fails without a majority of the
    // replicas and of `previous`.
    pub(crate) fn adopt(&self, route: &SegmentRoute, local: NodeId) -> Result<(NodeId, Claimed)> {
        if let Some(generation) = self.refused {
            return Err(Error::conflict(format!(
                "the claim of log {} was refused: it moved to generation {generation}",
                route.log
            )));
        }

        for (set, previous) in [(&route.replicas, false), (&route.previous, true)] {
            if previous && skips_previous() {
                continue;
            }

            if set.is_empty() {
                continue;
            }

            let answered = set
                .iter()
                .filter(|node| self.answers.contains_key(node))
                .count();
            let needed = majority(set.len());
            if answered < needed {
                let missed: Vec<String> = self
                    .missed
                    .iter()
                    .map(|(node, reason)| format!("{node}: {reason}"))
                    .collect();
                return Err(Error::busy(format!(
                    "the claim of log {} reached {answered} of the {needed} replicas it needs ({})",
                    route.log,
                    missed.join("; ")
                )));
            }
        }

        let best = self
            .answers
            .values()
            .map(rank)
            .max()
            .ok_or_else(|| Error::busy(format!("no replica of log {} answered", route.log)))?;
        let node = if self
            .answers
            .get(&local)
            .is_some_and(|claimed| rank(claimed) == best)
        {
            local
        } else {
            self.answers
                .iter()
                .find(|(_, claimed)| rank(claimed) == best)
                .map(|(node, _)| *node)
                .ok_or_else(|| Error::internal("a claim's best answer vanished"))?
        };
        Ok((node, self.answers[&node].clone()))
    }
}

// Whether a claim leaves out the replicas before a change, which the
// simulation's mutation does to show that they are needed.
fn skips_previous() -> bool {
    #[cfg(test)]
    return mutated(Mutation::SkipPrevious);
    #[cfg(not(test))]
    false
}

// The order in which a claim adopts logs; the simulation's mutations swap in
// the orders that lose acknowledged entries.
fn rank(claimed: &Claimed) -> (u64, u64) {
    #[cfg(test)]
    {
        if mutated(Mutation::HighestIndex) {
            return (0, claimed.last_index());
        }
        if mutated(Mutation::LastEntry) {
            return (
                claimed.last.map_or(0, |last| last.generation),
                claimed.last_index(),
            );
        }
    }
    claimed.rank()
}

struct Progress {
    // Where the log this generation adopted ends.
    end: u64,

    last: Option<Position>,

    committed: u64,

    // The last index each replica holds at this generation.
    matched: BTreeMap<NodeId, u64>,

    // A replica accepted this newer generation.
    fenced: Option<u64>,

    stopped: bool,
}

struct Inner {
    route: SegmentRoute,

    local: NodeId,

    store: Arc<Mutex<SegmentStore>>,

    peers: Arc<dyn Peers>,

    progress: Mutex<Progress>,

    committed: watch::Sender<u64>,

    wake: Notify,

    tasks: Mutex<Vec<AbortHandle>>,

    // The index of the newest snapshot a majority holds, as far as this
    // generation knows, locked while a snapshot is on its way to them.
    snapshot: AsyncMutex<u64>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
    }
}

// Where an append put its entries, and what its check answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Placed<T> {
    pub value: T,

    pub first: u64,

    pub last: u64,
}

// The sequencer of one log at one generation, on a worker that keeps one of
// its replicas: it claims the generation, adopts and aligns the log, then
// takes appends and sends them to the replicas in order, each acknowledged
// once a majority hold it.
#[derive(Clone)]
pub struct Sequencer {
    inner: Arc<Inner>,
}

impl Sequencer {
    // Claims the route's generation and aligns the replicas.
    pub async fn start(
        route: SegmentRoute,
        local: NodeId,
        store: Arc<Mutex<SegmentStore>>,
        peers: Arc<dyn Peers>,
    ) -> Result<Self> {
        if !route.replicas.contains(&local) {
            return Err(Error::invalid(format!(
                "worker {local} sequences log {} without keeping one of its replicas",
                route.log
            )));
        }

        let (committed, _) = watch::channel(0);
        let sequencer = Self {
            inner: Arc::new(Inner {
                route: route.clone(),
                local,
                store,
                peers,
                progress: Mutex::new(Progress {
                    end: 0,
                    last: None,
                    committed: 0,
                    matched: BTreeMap::new(),
                    fenced: None,
                    stopped: false,
                }),
                committed,
                wake: Notify::new(),
                tasks: Mutex::new(Vec::new()),
                snapshot: AsyncMutex::new(0),
            }),
        };

        let round = sequencer.claim().await;
        let (source, adopted) = round.adopt(&route, local)?;
        let local_claim = round
            .answers
            .get(&local)
            .cloned()
            .ok_or_else(|| Error::internal("a sequencer's own replica didn't answer"))?;
        if source != local && adopted.rank() != local_claim.rank() {
            sequencer.copy_from(source, &adopted, &local_claim).await?;
        }

        // An empty append at the adopted end makes this replica's log the
        // generation's: it cuts any longer stale suffix.
        let end = adopted.last_index();
        sequencer
            .append_adopted(adopted.last, Vec::new(), end)
            .await?;
        {
            let mut progress = lock(&sequencer.inner.progress);
            progress.end = end;
            progress.last = adopted.last;
            progress.matched.insert(local, end);
        }

        for node in sequencer.others() {
            let next = round
                .answers
                .get(&node)
                .map_or(end + 1, |claimed| claimed.committed + 1);
            sequencer.replicate(Follower {
                node,
                next,
                aligned: false,
                committed: 0,
            });
        }

        sequencer.recompute();
        sequencer.wait(end, Instant::now() + ALIGN_TIMEOUT).await?;
        Ok(sequencer)
    }

    pub fn route(&self) -> &SegmentRoute {
        &self.inner.route
    }

    // Where the log of the generations before ends.
    pub fn end(&self) -> u64 {
        lock(&self.inner.progress).end
    }

    pub fn committed(&self) -> u64 {
        lock(&self.inner.progress).committed
    }

    pub fn store(&self) -> &Arc<Mutex<SegmentStore>> {
        &self.inner.store
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.inner.committed.subscribe()
    }

    pub fn stop(&self) {
        lock(&self.inner.progress).stopped = true;
        self.wake_all();
        for task in lock(&self.inner.tasks).drain(..) {
            task.abort();
        }
    }

    // Writes entries to this worker's replica at the next indexes and
    // hands them to the replicators; `wait` then tells when a majority
    // holds them. `check` runs first, under the lock that orders appends,
    // with the index the first entry will take.
    pub fn append<T>(
        &self,
        check: impl FnOnce(u64) -> Result<(T, Vec<Vec<u8>>)>,
    ) -> Result<Placed<T>> {
        let inner = &self.inner;
        let mut progress = lock(&inner.progress);
        self.usable(&progress)?;
        let prev = progress.last;
        let first = prev.map_or(1, |prev| prev.index + 1);
        let (value, batch) = check(first)?;
        if batch.is_empty() {
            return Err(Error::invalid("an append holds at least one entry"));
        }

        let entries: Vec<Entry> = batch
            .into_iter()
            .zip(first..)
            .map(|(data, index)| Entry {
                index,
                generation: inner.route.generation,
                data,
            })
            .collect();
        let last = first + len_u64(entries.len()) - 1;
        let reply = replica::serve(
            &mut lock(&inner.store),
            inner.route.routed(),
            inner.local,
            &Request::Append {
                log: inner.route.log.clone(),
                generation: inner.route.generation,
                prev,
                entries,
                committed: progress.committed,
                end: progress.end,
            },
        )?;
        if reply != (Reply::Appended { through: last }) {
            drop(progress);
            return Err(self.unexpected(inner.local, &reply));
        }

        progress.last = Some(Position {
            index: last,
            generation: inner.route.generation,
        });
        progress.matched.insert(inner.local, last);
        drop(progress);
        self.recompute();
        inner.wake.notify_waiters();
        Ok(Placed { value, first, last })
    }

    // Waits until `index` is committed.
    pub async fn wait(&self, index: u64, deadline: Instant) -> Result<()> {
        let mut committed = self.inner.committed.subscribe();
        loop {
            {
                let progress = lock(&self.inner.progress);
                if progress.committed >= index {
                    return Ok(());
                }

                self.usable(&progress)?;
            }
            match time::timeout_at(deadline, committed.changed()).await {
                Ok(Ok(())) => {}
                Ok(Err(_)) => {
                    return Err(Error::busy(format!(
                        "the sequencer of log {} stopped",
                        self.inner.route.log
                    )));
                }
                Err(_) => {
                    return Err(Error::timed_out(format!(
                        "no majority of log {}'s replicas took index {index} in time",
                        self.inner.route.log
                    )));
                }
            }
        }
    }

    // Confirms at a majority that this generation is still the newest, and
    // answers the commit index from before the confirmation.
    pub async fn confirm(&self) -> Result<u64> {
        let committed = {
            let progress = lock(&self.inner.progress);
            self.usable(&progress)?;
            progress.committed
        };
        let request = Request::Confirm {
            log: self.inner.route.log.clone(),
            generation: self.inner.route.generation,
        };
        let needed = majority(self.inner.route.replicas.len());
        let confirmed = |replies: &BTreeMap<NodeId, Result<Reply>>| {
            replies
                .values()
                .filter(|reply| matches!(reply, Ok(Reply::Confirmed)))
                .count()
        };
        let replies = self
            .ask(
                &request,
                &self.inner.route.replicas,
                |replies| refused(replies).is_some() || confirmed(replies) >= needed,
                Duration::ZERO,
            )
            .await;
        if let Some(generation) = refused(&replies) {
            return Err(self.fence(generation));
        }

        let confirmed = confirmed(&replies);
        if confirmed < needed {
            return Err(Error::busy(format!(
                "{confirmed} of the {needed} replicas of log {} confirmed its generation",
                self.inner.route.log
            )));
        }
        Ok(committed)
    }

    // Takes the snapshot whose bytes were written to this worker's replica
    // with `SegmentStore::write_snapshot_part`, unless it holds it already,
    // and sends it to every other replica; answers once a majority hold it.
    // Its index must be committed.
    pub async fn commit_snapshot(&self, snapshot: &SnapshotMeta) -> Result<()> {
        {
            let progress = lock(&self.inner.progress);
            self.usable(&progress)?;
            if snapshot.index > progress.committed {
                return Err(Error::invalid(format!(
                    "a snapshot of log {} at index {} is past its committed index {}",
                    self.inner.route.log, snapshot.index, progress.committed
                )));
            }
        }

        // A retry waits here for the first try, which may still be sending.
        let mut spread = self.inner.snapshot.lock().await;
        let expected = lock(&self.inner.store).generation_at(snapshot.index);
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(Error::invalid(format!(
                "a snapshot of log {} names the wrong generation for index {}",
                self.inner.route.log, snapshot.index
            )));
        }

        self.finish_local(snapshot).await?;
        if *spread < snapshot.index {
            self.distribute(snapshot).await?;
            *spread = snapshot.index;
        }
        Ok(())
    }

    // Starts an empty log after a snapshot whose bytes were written to this
    // worker's replica with `SegmentStore::write_snapshot_part`, as a copy of
    // another log does: the snapshot takes the place of every entry through
    // its index, and appends follow it. The replicators send it to the other
    // replicas; answers once a majority hold it, also when an earlier call
    // seeded the log and failed before that. A log is only ever seeded with
    // the state of one source, so a replica that kept the snapshot of a seed
    // which reached no majority holds nothing that a later one contradicts.
    pub async fn seed(&self, snapshot: &SnapshotMeta) -> Result<()> {
        let inner = &self.inner;
        let held = lock(&inner.store).find_snapshot(snapshot.index) == Some(snapshot);
        let last = {
            let progress = lock(&inner.progress);
            self.usable(&progress)?;
            progress.last
        };
        if last.is_some() && !held {
            return Err(Error::conflict(format!(
                "log {} isn't empty, so a snapshot can't start it",
                inner.route.log
            )));
        }

        if last.is_none() {
            if snapshot.generation != inner.route.generation {
                return Err(Error::invalid(format!(
                    "a snapshot that starts log {} names its generation, {}",
                    inner.route.log, inner.route.generation
                )));
            }

            self.finish_local(snapshot).await?;
            {
                let mut progress = lock(&inner.progress);
                progress.last = Some(Position {
                    index: snapshot.index,
                    generation: snapshot.generation,
                });
                progress.matched.insert(inner.local, snapshot.index);
            }

            self.recompute();
            inner.wake.notify_waiters();
        }
        self.wait(snapshot.index, Instant::now() + SEED_TIMEOUT)
            .await
    }

    // Takes the snapshot whose parts this worker's replica already has.
    async fn finish_local(&self, snapshot: &SnapshotMeta) -> Result<()> {
        if lock(&self.inner.store)
            .find_snapshot(snapshot.index)
            .is_some()
        {
            return Ok(());
        }

        self.install_part(
            self.inner.local,
            snapshot,
            snapshot.size_bytes,
            Vec::new(),
            true,
        )
        .await
    }

    // Sends the snapshot this worker's replica holds to every other replica,
    // and answers once a majority hold it.
    async fn distribute(&self, snapshot: &SnapshotMeta) -> Result<()> {
        let needed = majority(self.inner.route.replicas.len());
        let held = |results: &BTreeMap<NodeId, Result<()>>| {
            1 + results.values().filter(|result| result.is_ok()).count()
        };
        let results = ask(
            self.others(),
            |node| {
                let (sequencer, snapshot) = (self.clone(), snapshot.clone());
                async move { sequencer.install(node, &snapshot).await }
            },
            |results| held(results) >= needed,
            Duration::ZERO,
        )
        .await;
        let held = held(&results);
        if held < needed {
            self.usable(&lock(&self.inner.progress))?;
            return Err(Error::busy(format!(
                "the snapshot of log {} at index {} reached {held} of the {needed} replicas it needs",
                self.inner.route.log, snapshot.index
            )));
        }
        Ok(())
    }

    // Drops entries through `through` on every replica that answers, as far
    // as each holds the snapshot; answers the first index this worker keeps.
    pub async fn trim(&self, through: u64) -> Result<u64> {
        let request = Request::Trim {
            log: self.inner.route.log.clone(),
            generation: self.inner.route.generation,
            through,
        };
        self.usable(&lock(&self.inner.progress))?;
        let mut replies = self
            .ask(
                &request,
                &self.inner.route.replicas,
                |_| false,
                Duration::ZERO,
            )
            .await;
        if let Some(generation) = refused(&replies) {
            return Err(self.fence(generation));
        }
        match replies.remove(&self.inner.local) {
            Some(Ok(Reply::Trimmed { first })) => Ok(first),
            Some(Ok(other)) => Err(self.unexpected(self.inner.local, &other)),
            Some(Err(error)) => Err(error),
            None => Err(Error::internal("this worker's replica didn't trim")),
        }
    }

    fn others(&self) -> impl Iterator<Item = NodeId> {
        let local = self.inner.local;
        self.inner
            .route
            .replicas
            .iter()
            .copied()
            .filter(move |node| *node != local)
    }

    fn usable(&self, progress: &Progress) -> Result<()> {
        if let Some(generation) = progress.fenced {
            return Err(self.moved(generation));
        }

        if progress.stopped {
            return Err(Error::busy(format!(
                "the sequencer of log {} at generation {} stopped",
                self.inner.route.log, self.inner.route.generation
            )));
        }
        Ok(())
    }

    fn moved(&self, generation: u64) -> Error {
        Error::conflict(format!(
            "log {} moved to generation {generation}",
            self.inner.route.log
        ))
    }

    // Ends this generation's work, since a replica refused it for a newer
    // one: whoever waits for a commit fails at once.
    fn fence(&self, generation: u64) -> Error {
        lock(&self.inner.progress).fenced = Some(generation);
        self.wake_all();
        self.moved(generation)
    }

    fn wake_all(&self) {
        self.inner.committed.send_modify(|_| {});
        self.inner.wake.notify_waiters();
    }

    // The error of a reply that isn't the one its request asks for.
    fn unexpected(&self, node: NodeId, reply: &Reply) -> Error {
        match reply {
            Reply::Refused { generation } => self.fence(*generation),
            Reply::Stale { generation } => Error::busy(format!(
                "worker {node} still has log {} at generation {generation}",
                self.inner.route.log
            )),
            _ => Error::unexpected_reply(format_args!(
                "worker {node}, which keeps log {},",
                self.inner.route.log
            )),
        }
    }

    // Runs work on this worker's replica off the async threads, since it
    // reads, writes, and syncs files.
    async fn on_store<T: Send + 'static>(
        &self,
        work: impl FnOnce(&mut SegmentStore) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let store = Arc::clone(&self.inner.store);
        let work = move || work(&mut lock(&store));
        // In place in the simulation, whose schedule and weakened rules
        // belong to its thread.
        #[cfg(test)]
        return async move { work() }.await;
        #[cfg(not(test))]
        task::spawn_blocking(work).await?
    }

    async fn send(&self, node: NodeId, request: Request) -> Result<Reply> {
        let inner = &self.inner;
        if node == inner.local {
            let routed = inner.route.routed();
            return self
                .on_store(move |store| replica::serve(store, routed, node, &request))
                .await;
        }
        with_deadline(
            REQUEST_TIMEOUT,
            &format!("worker {node}'s answer for log {}", inner.route.log),
            inner.peers.send(node, request),
        )
        .await?
    }

    async fn ask(
        &self,
        request: &Request,
        nodes: &[NodeId],
        enough: impl Fn(&BTreeMap<NodeId, Result<Reply>>) -> bool,
        grace: Duration,
    ) -> BTreeMap<NodeId, Result<Reply>> {
        ask(
            nodes.iter().copied(),
            |node| {
                let (sequencer, request) = (self.clone(), request.clone());
                async move { sequencer.send(node, request).await }
            },
            enough,
            grace,
        )
        .await
    }

    async fn claim(&self) -> ClaimRound {
        let route = &self.inner.route;
        let previous: &[NodeId] = if skips_previous() {
            &[]
        } else {
            &route.previous
        };
        let targets: Vec<NodeId> = route
            .replicas
            .iter()
            .chain(previous)
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let request = Request::Claim {
            log: route.log.clone(),
            generation: route.generation,
        };
        // A majority of each set is enough to adopt from, so a lost worker's
        // timeout doesn't hold the claim; a refusal ends it early too.
        let claimed = |set: &[NodeId], replies: &BTreeMap<NodeId, Result<Reply>>| {
            set.is_empty()
                || set
                    .iter()
                    .filter(|node| matches!(replies.get(node), Some(Ok(Reply::Claimed(_)))))
                    .count()
                    >= majority(set.len())
        };
        let enough = |replies: &BTreeMap<NodeId, Result<Reply>>| {
            refused(replies).is_some()
                || claimed(&route.replicas, replies) && claimed(previous, replies)
        };
        let replies = self.ask(&request, &targets, enough, CLAIM_GRACE).await;
        let mut round = ClaimRound {
            answers: BTreeMap::new(),
            refused: refused(&replies),
            missed: BTreeMap::new(),
        };
        for (node, reply) in replies {
            match reply {
                Ok(Reply::Claimed(claimed)) => {
                    round.answers.insert(node, claimed);
                }
                Ok(other) => {
                    round
                        .missed
                        .insert(node, self.unexpected(node, &other).report());
                }
                Err(error) => {
                    round.missed.insert(node, error.report());
                }
            }
        }
        round
    }

    // Copies the adopted log from `source` to this worker's replica: its
    // snapshot when this replica is behind the source's trim point, then
    // the entries after this replica's commit index.
    async fn copy_from(&self, source: NodeId, adopted: &Claimed, local: &Claimed) -> Result<()> {
        let route = &self.inner.route;
        let mut from = local.committed + 1;
        if from < adopted.first() {
            let snapshot = adopted.snapshot.clone().ok_or_else(|| {
                Error::corrupt(format!(
                    "worker {source} trimmed log {} without a snapshot",
                    route.log
                ))
            })?;
            self.fetch_snapshot(source, &snapshot).await?;
            from = snapshot.index + 1;
        }

        let through = adopted.last_index();
        while from <= through {
            let request = Request::Fetch {
                log: route.log.clone(),
                generation: route.generation,
                from,
            };
            let entries: Vec<Entry> = match self.send(source, request).await? {
                Reply::Entries { entries } => entries
                    .into_iter()
                    .take_while(|entry| entry.index <= through)
                    .collect(),
                other => return Err(self.unexpected(source, &other)),
            };
            let Some(last) = entries.last().map(|entry| entry.index) else {
                return Err(Error::busy(format!(
                    "worker {source} sent none of log {} from index {from}",
                    route.log
                )));
            };
            let prev = lock(&self.inner.store).position_at(from - 1);
            self.append_adopted(prev, entries, through).await?;
            from = last + 1;
        }
        Ok(())
    }

    // Appends entries of the log this generation adopts, which ends at `end`,
    // to this worker's replica.
    async fn append_adopted(
        &self,
        prev: Option<Position>,
        entries: Vec<Entry>,
        end: u64,
    ) -> Result<()> {
        let request = Request::Append {
            log: self.inner.route.log.clone(),
            generation: self.inner.route.generation,
            prev,
            entries,
            committed: 0,
            end,
        };
        match self.send(self.inner.local, request).await? {
            Reply::Appended { .. } => Ok(()),
            other => Err(self.unexpected(self.inner.local, &other)),
        }
    }

    async fn fetch_snapshot(&self, source: NodeId, snapshot: &SnapshotMeta) -> Result<()> {
        let route = &self.inner.route;
        let mut offset = 0;
        loop {
            let request = Request::FetchSnapshot {
                log: route.log.clone(),
                generation: route.generation,
                index: snapshot.index,
                offset,
            };
            let data = match self.send(source, request).await? {
                Reply::Snapshot { data, .. } => data,
                other => return Err(self.unexpected(source, &other)),
            };
            let size = len_u64(data.len());
            let last = offset + size >= snapshot.size_bytes;
            if size == 0 && !last {
                return Err(Error::busy(format!(
                    "worker {source} sent an empty part of the snapshot of log {}",
                    route.log
                )));
            }

            self.install_part(self.inner.local, snapshot, offset, data, last)
                .await?;
            if last {
                return Ok(());
            }

            offset += size;
        }
    }

    // Sends this worker's snapshot to `node` in parts.
    async fn install(&self, node: NodeId, snapshot: &SnapshotMeta) -> Result<()> {
        let index = snapshot.index;
        let mut offset = 0;
        loop {
            let data = self
                .on_store(move |store| store.read_snapshot_part(index, offset))
                .await?;
            let size = len_u64(data.len());
            let last = offset + size >= snapshot.size_bytes;
            self.install_part(node, snapshot, offset, data, last)
                .await?;
            if last {
                return Ok(());
            }

            offset += size;
        }
    }

    async fn install_part(
        &self,
        node: NodeId,
        snapshot: &SnapshotMeta,
        offset: u64,
        data: Vec<u8>,
        last: bool,
    ) -> Result<()> {
        let route = &self.inner.route;
        let request = Request::Install {
            log: route.log.clone(),
            generation: route.generation,
            snapshot: snapshot.clone(),
            keep: route.keep_snapshots,
            offset,
            data,
            last,
        };
        match self.send(node, request).await? {
            Reply::Installed => Ok(()),
            other => Err(self.unexpected(node, &other)),
        }
    }

    fn replicate(&self, follower: Follower) {
        let weak = Arc::downgrade(&self.inner);
        let task = tokio::spawn(replicator(weak, follower));
        lock(&self.inner.tasks).push(task.abort_handle());
    }

    // Raises the commit index to what a majority holds.
    fn recompute(&self) {
        let inner = &self.inner;
        let committed = {
            let mut progress = lock(&inner.progress);
            let mut matched: Vec<u64> = inner
                .route
                .replicas
                .iter()
                .map(|node| progress.matched.get(node).copied().unwrap_or_default())
                .collect();
            matched.sort_unstable_by(|a, b| b.cmp(a));
            let reach = matched
                .get(acknowledging(inner.route.replicas.len()) - 1)
                .copied()
                .unwrap_or_default();
            // Part of the adopted log on a majority is not yet safe from a
            // later claim, which may adopt a log without it.
            if reach <= progress.committed || reach < progress.end {
                return;
            }

            progress.committed = reach;
            reach
        };
        lock(&inner.store).observe_commit(committed);
        inner.committed.send_replace(committed);
    }

    // Sends one replica what it lacks next, and answers whether it lacked
    // anything.
    async fn advance(&self, follower: &mut Follower) -> Result<bool> {
        let route = &self.inner.route;
        let (last, committed, end) = {
            let progress = lock(&self.inner.progress);
            self.usable(&progress)?;
            (
                progress.last.map_or(0, |last| last.index),
                progress.committed,
                progress.end,
            )
        };
        if follower.aligned && follower.next > last && follower.committed >= committed {
            return Ok(false);
        }

        let next = follower.next;
        let lacks = self
            .on_store(move |store| Lacks::of(store, next, last))
            .await?;
        let (prev, entries) = match lacks {
            Lacks::Entries { prev, entries } => (prev, entries),
            Lacks::Snapshot(snapshot) => {
                self.install(follower.node, &snapshot).await?;
                follower.next = snapshot.index + 1;
                // The append that follows tells that the replica holds it.
                follower.aligned = false;
                return Ok(true);
            }
        };
        let request = Request::Append {
            log: route.log.clone(),
            generation: route.generation,
            prev,
            entries,
            committed,
            end,
        };
        match self.send(follower.node, request).await? {
            Reply::Appended { through } => {
                follower.aligned = true;
                follower.committed = committed;
                follower.next = through + 1;
                {
                    let mut progress = lock(&self.inner.progress);
                    let matched = progress.matched.entry(follower.node).or_default();
                    *matched = (*matched).max(through);
                }

                self.recompute();
            }
            Reply::Diverged {
                last,
                committed,
                log_generation,
            } => {
                follower.next = if log_generation == route.generation {
                    last.map_or(1, |last| last.index + 1)
                } else {
                    committed + 1
                };
            }
            other => return Err(self.unexpected(follower.node, &other)),
        }
        Ok(true)
    }
}

// The newest generation a replica refused a request for.
fn refused(replies: &BTreeMap<NodeId, Result<Reply>>) -> Option<u64> {
    replies
        .values()
        .filter_map(|reply| match reply {
            Ok(Reply::Refused { generation }) => Some(*generation),
            _ => None,
        })
        .max()
}

// Asks every node, each in its own task, and gathers their answers until all
// are in or `grace` has passed since `enough` held for those so far.
async fn ask<T, F>(
    nodes: impl IntoIterator<Item = NodeId>,
    send: impl Fn(NodeId) -> F,
    enough: impl Fn(&BTreeMap<NodeId, Result<T>>) -> bool,
    grace: Duration,
) -> BTreeMap<NodeId, Result<T>>
where
    T: Send + 'static,
    F: Future<Output = Result<T>> + Send + 'static,
{
    let (sent, mut received) = mpsc::unbounded_channel();
    for node in nodes {
        let answer = send(node);
        let sent = sent.clone();
        tokio::spawn(async move {
            let _ = sent.send((node, answer.await));
        });
    }

    drop(sent);
    let mut answers = BTreeMap::new();
    while !enough(&answers) {
        let Some((node, answer)) = received.recv().await else {
            return answers;
        };
        answers.insert(node, answer);
    }

    let deadline = Instant::now() + grace;
    while let Ok(Some((node, answer))) = time::timeout_at(deadline, received.recv()).await {
        answers.insert(node, answer);
    }
    answers
}

// A replica as its replicator knows it.
struct Follower {
    node: NodeId,

    // The index it takes next.
    next: u64,

    // Whether it answered an append at this generation, which makes its log
    // this generation's; until then an empty append is sent too.
    aligned: bool,

    // The commit index it was last sent.
    committed: u64,
}

// What a replica lacks from an index on: entries after `prev`, at most a
// message of them, or the snapshot before the first entry kept.
enum Lacks {
    Entries {
        prev: Option<Position>,
        entries: Vec<Entry>,
    },

    Snapshot(SnapshotMeta),
}

impl Lacks {
    fn of(store: &SegmentStore, next: u64, last: u64) -> Result<Self> {
        if next < store.first() {
            return store
                .snapshot()
                .cloned()
                .map(Self::Snapshot)
                .ok_or_else(|| Error::corrupt("a trimmed log holds no snapshot"));
        }

        let prev = store.position_at(next - 1);
        if next > 1 && prev.is_none() {
            return Err(Error::busy(format!(
                "a replica holds entry {}, which this worker lacks",
                next - 1
            )));
        }
        Ok(Self::Entries {
            prev,
            entries: store.read(next, last, usize::MAX, MAX_MESSAGE_DATA_BYTES)?,
        })
    }
}

// Sends one replica the entries it lacks, in order, and the commit index,
// until the sequencer stops.
async fn replicator(inner: Weak<Inner>, mut follower: Follower) {
    let mut retry = Backoff::new(RETRY_DELAY, MAX_RETRY_DELAY);
    while let Some(inner) = inner.upgrade() {
        let sequencer = Sequencer { inner };
        match sequencer.advance(&mut follower).await {
            Ok(true) => retry.reset(),
            Ok(false) => {
                let _ = time::timeout(COMMIT_INTERVAL, sequencer.inner.wake.notified()).await;
            }
            Err(_) => {
                if sequencer.usable(&lock(&sequencer.inner.progress)).is_err() {
                    return;
                }

                drop(sequencer);
                time::sleep(retry.next()).await;
            }
        }
    }
}

#[cfg(test)]
mod tests;
