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
//   has fsynced it. The commit index and the trim point ride on the next
//   append, or on an empty one if no entry waits.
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
//   replicas to it, from each one's commit index, with the newest snapshot
//   that any of them holds. The whole adopted log is then committed; nothing
//   is before that, since a replica that holds only part of it keeps its old
//   log generation, which a later claim may pass over.
// - Settling. The controller drops `previous` once the new sequencer has
//   aligned a majority, and only then does it take calls. Until then a later
//   claim reaches the replicas before the change and not these, so what is
//   committed here may still be replaced, and no replica is told of it.
// - Why nothing acknowledged is lost. An entry acknowledged at generation g
//   is on a majority of g's replicas, all at log generation g. A later claim
//   reaches a majority of the same replicas, or of `previous` while a change
//   is unsettled, so it finds a log of log generation g or newer that holds
//   the entry, and every newer log generation was given only to replicas
//   holding a whole adopted log that held it. Comparing the generation of
//   the last entry instead lets a claim adopt a suffix an older generation
//   left over one a later generation served; the highest index alone adopts
//   a longer unacknowledged suffix over an acknowledged one. The tests in
//   `tests.rs` fail under both.
// - Damage. A replica that finds entries gone which it had synced takes the
//   generation of a claim, but its log doesn't count: the claim needs enough
//   undamaged ones that every acknowledged entry is on one of them, two of
//   three or one of two, and the log stops without them. The sequencer copies
//   its log over a damaged one, which counts again once it holds everything
//   that was committed by then.
// - Snapshots and trims. A snapshot is an application's bytes at a
//   committed index, and is kept once a majority holds it; each replica gets
//   it in parts after the entries it covers. A replica trims only up to its
//   own oldest snapshot. One that lacks the entry before the sequencer's
//   first gets that one's oldest snapshot and starts its log over after the
//   trim point.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU16, Ordering},
    },
    time::Duration,
};

use capsid_core::{Category, ErrorReport as _, len_u64, retry::Backoff, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::{NodeId, cluster::majority};
use capsid_quorum::{
    CLAIM_GRACE, ClaimAnswers, Peers, Quorum, REQUEST_TIMEOUT, ask, offload, send,
};
use tokio::{
    sync::watch,
    task::AbortHandle,
    time::{self, Instant},
};

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    protocol::{Claimed, MAX_MESSAGE_DATA_BYTES, MAX_MESSAGE_ENTRIES, Reply, Request},
    replica::{self, Routed},
    store::{Entry, Position, SegmentStore, SnapshotMeta},
};

// How long a majority may take to hold the log that a new sequencer adopted
// or that a snapshot started, which may be a large copy.
const ALIGN_TIMEOUT: Duration = Duration::from_mins(2);

// How long a majority may take to hold a snapshot.
const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(30);

// How long a replicator waits after a failed request, at first and at most.
const RETRY_DELAY: Duration = Duration::from_millis(200);

const MAX_RETRY_DELAY: Duration = Duration::from_secs(2);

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

    // The last index that the controller knows a majority held, 0 for none.
    pub reached: u64,

    // A person accepted the loss of what is damaged or missing.
    pub reopen: bool,
}

impl SegmentRoute {
    pub fn routed(&self) -> Routed {
        Routed {
            generation: self.generation,
            sequencer: self.sequencer,
        }
    }
}

// The log that a claim adopts: that of the undamaged replica with the greatest
// (log generation, last index), this worker's on a tie.
struct Adopted {
    source: NodeId,

    log: Claimed,

    // The index of the newest snapshot that any undamaged replica holds.
    snapshot: u64,
}

impl Adopted {
    fn of(claim: &ClaimAnswers<Claimed>, log: &str, local: NodeId) -> Result<Self> {
        claim
            .whole()
            .max_by_key(|(node, claimed)| (rank(claimed), *node == local))
            .map(|(source, log)| Self {
                source,
                log: log.clone(),
                snapshot: claim
                    .whole()
                    .map(|(_, claimed)| claimed.snapshot_index())
                    .max()
                    .unwrap_or_default(),
            })
            .ok_or_else(|| Error::busy(format!("no replica of log {log} answered")))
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

// Whether a replica's log counts in a claim.
fn counts(claimed: &Claimed) -> bool {
    #[cfg(test)]
    if mutated(Mutation::CountDamaged) {
        return true;
    }
    !claimed.damaged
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

// What a replica holds of this generation's log, as it last answered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Held {
    last: u64,

    // The index of its newest snapshot.
    snapshot: u64,

    // Whether it counts toward a majority.
    whole: bool,
}

#[derive(Default)]
struct Progress {
    // Where the log this generation adopted ends.
    end: u64,

    last: Option<Position>,

    // The last index that a majority holds.
    committed: u64,

    // Whether every later claim reaches a majority of these replicas: the
    // controller recorded this generation, or its replicas are those of the
    // one before.
    settled: bool,

    replicas: BTreeMap<NodeId, Held>,

    // The replicas found damaged since the last report of them.
    damaged: BTreeSet<NodeId>,

    // A replica accepted this newer generation.
    fenced: Option<u64>,

    stopped: bool,
}

struct Inner {
    route: SegmentRoute,

    local: NodeId,

    store: Arc<Mutex<SegmentStore>>,

    peers: Arc<dyn Peers<Request, Reply>>,

    keep_snapshots: AtomicU16,

    progress: Mutex<Progress>,

    // Marked after every change of `progress`, and of the store's snapshots and
    // trim point: whoever waits for one looks again.
    changed: watch::Sender<()>,

    tasks: Mutex<Vec<AbortHandle>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
    }
}

// What came of claiming a generation.
pub enum Started {
    Serving(Sequencer),

    // Entries or snapshots are missing, or may be, and why.
    Damaged(String),
}

impl Progress {
    // The commit index as the replicas may know it. Before the generation is
    // settled, a later claim may adopt a log without what this one committed.
    fn known_committed(&self) -> u64 {
        if self.settled { self.committed } else { 0 }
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
        peers: Arc<dyn Peers<Request, Reply>>,
    ) -> Result<Started> {
        if !route.replicas.contains(&local) {
            return Err(Error::invalid(format!(
                "worker {local} sequences log {} without keeping one of its replicas",
                route.log
            )));
        }

        let sequencer = Self {
            inner: Arc::new(Inner {
                route: route.clone(),
                local,
                store,
                peers,
                keep_snapshots: AtomicU16::new(route.keep_snapshots),
                progress: Mutex::default(),
                changed: watch::Sender::new(()),
                tasks: Mutex::default(),
            }),
        };

        let claim = sequencer.claim().await;
        claim.check(&format!("log {}", route.log))?;
        if let Some(reason) = claim.uncertain() {
            return Ok(Started::Damaged(reason));
        }

        let mut adopted = Adopted::of(&claim, &route.log, local)?;
        if adopted.log.last_index() < route.reached && !route.reopen {
            return Ok(Started::Damaged(format!(
                "its replicas hold it through index {}, and it had reached index {}",
                adopted.log.last_index(),
                route.reached
            )));
        }

        let local_claim = claim
            .answers()
            .get(&local)
            .cloned()
            .ok_or_else(|| Error::internal("a sequencer's own replica didn't answer"))?;
        if (local_claim.damaged || adopted.log.rank() != local_claim.rank())
            && let Some(error) = sequencer.copy_log(&claim, &adopted, &local_claim).await?
        {
            return Ok(Started::Damaged(format!(
                "no replica has a whole snapshot of what was trimmed: {}",
                error.report()
            )));
        }

        if let Some(error) = sequencer.copy_snapshot(&claim, &adopted).await? {
            if !route.reopen {
                return Ok(Started::Damaged(format!(
                    "no replica has the newest snapshot whole: {}",
                    error.report()
                )));
            }

            adopted.snapshot = 0;
        }

        // An empty append at the adopted end makes this replica's log the
        // generation's: it cuts any longer stale suffix.
        let end = adopted.log.last_index();
        sequencer
            .append_adopted(adopted.log.last, Vec::new(), &adopted)
            .await?;
        let snapshot = lock(&sequencer.inner.store).snapshot_index();
        {
            let mut progress = lock(&sequencer.inner.progress);
            progress.end = end;
            progress.last = adopted.log.last;
            progress.settled = route.previous.is_empty();
            progress.replicas.insert(
                local,
                Held {
                    last: end,
                    snapshot,
                    whole: true,
                },
            );
            progress.damaged.clone_from(claim.damaged_replicas());
        }

        for node in sequencer.others() {
            let next = claim
                .answers()
                .get(&node)
                .map_or(end + 1, |claimed| claimed.committed + 1);
            sequencer.replicate(Follower {
                node,
                next,
                whole: false,
                committed: 0,
                first: 1,
            });
        }

        sequencer.recompute();
        let aligned = sequencer
            .until(Instant::now() + ALIGN_TIMEOUT, |progress| {
                progress.committed >= end && sequencer.is_kept(progress, snapshot)
            })
            .await?;
        if !aligned {
            return Err(Error::timed_out(format!(
                "no majority of log {}'s replicas took the log it adopted in time",
                route.log
            )));
        }
        Ok(Started::Serving(sequencer))
    }

    pub fn route(&self) -> &SegmentRoute {
        &self.inner.route
    }

    // Where the log of the generations before ends.
    pub fn end(&self) -> u64 {
        lock(&self.inner.progress).end
    }

    // The index that the next entry gets.
    pub fn next(&self) -> u64 {
        lock(&self.inner.progress)
            .last
            .map_or(1, |last| last.index + 1)
    }

    // Changes how many snapshots each replica keeps from the next one on.
    pub fn keep_snapshots(&self, keep: u16) {
        self.inner.keep_snapshots.store(keep, Ordering::Relaxed);
    }

    pub fn committed(&self) -> u64 {
        lock(&self.inner.progress).committed
    }

    // Takes note that the controller recorded this generation, so that every
    // later claim reaches its replicas. Appends may follow.
    pub fn settle(&self) {
        lock(&self.inner.progress).settled = true;
        self.tell_committed();
        self.inner.changed.send_replace(());
    }

    // The replicas that this generation found damaged since the last call.
    pub fn take_damaged(&self) -> BTreeSet<NodeId> {
        mem::take(&mut lock(&self.inner.progress).damaged)
    }

    pub fn store(&self) -> &Arc<Mutex<SegmentStore>> {
        &self.inner.store
    }

    pub fn stop(&self) {
        lock(&self.inner.progress).stopped = true;
        self.inner.changed.send_replace(());
        for task in lock(&self.inner.tasks).drain(..) {
            task.abort();
        }
    }

    // Writes entries to this worker's replica at the next indexes and
    // hands them to the replicators; `wait` then tells when a majority
    // holds them. `check` runs first, under the lock that orders appends,
    // with the index the first entry will take.
    pub fn append<T, E: From<Error>>(
        &self,
        check: impl FnOnce(u64) -> Result<(T, Vec<Vec<u8>>), E>,
    ) -> Result<Placed<T>, E> {
        let inner = &self.inner;
        let mut progress = lock(&inner.progress);
        self.usable(&progress)?;
        let prev = progress.last;
        let first = prev.map_or(1, |prev| prev.index + 1);
        let (value, batch) = check(first)?;
        if batch.is_empty() {
            return Err(Error::invalid("an append holds at least one entry").into());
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
                committed: progress.known_committed(),
                end: progress.end,
                first: 1,
                snapshot: 0,
            },
        )?;
        if !matches!(reply, Reply::Appended { through, .. } if through == last) {
            drop(progress);
            return Err(self.unexpected(inner.local, &reply).into());
        }

        progress.last = Some(Position {
            index: last,
            generation: inner.route.generation,
        });
        progress.replicas.entry(inner.local).or_default().last = last;
        drop(progress);
        self.recompute();
        Ok(Placed { value, first, last })
    }

    // Waits until `index` is committed, and answers whether it was by the
    // deadline.
    pub async fn reaches(&self, index: u64, deadline: Instant) -> Result<bool> {
        self.until(deadline, |progress| progress.committed >= index)
            .await
    }

    // Waits until `index` is committed.
    pub async fn wait(&self, index: u64, deadline: Instant) -> Result<()> {
        self.reaches(index, deadline)
            .await?
            .then_some(())
            .ok_or_else(|| {
                Error::timed_out(format!(
                    "no majority of log {}'s replicas took index {index} in time",
                    self.inner.route.log
                ))
            })
    }

    // Waits until `done`, and answers whether it was by the deadline.
    async fn until(&self, deadline: Instant, done: impl Fn(&Progress) -> bool) -> Result<bool> {
        let mut changed = self.inner.changed.subscribe();
        loop {
            {
                let progress = lock(&self.inner.progress);
                if done(&progress) {
                    return Ok(true);
                }

                self.usable(&progress)?;
            }
            // The sender lives as long as this sequencer.
            if time::timeout_at(deadline, changed.changed()).await.is_err() {
                return Ok(false);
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
        let mut confirmed = 0;
        let mut refused = None;
        self.ask(
            &request,
            self.inner.route.replicas.iter().copied(),
            |_, reply| {
                match reply {
                    Ok(Reply::Confirmed) => confirmed += 1,
                    Ok(Reply::Refused { generation }) => refused = Some(generation),
                    _ => {}
                }
                refused.is_some() || confirmed >= needed
            },
            Duration::ZERO,
        )
        .await;
        if let Some(generation) = refused {
            return Err(self.fence(generation));
        }

        if confirmed < needed {
            return Err(Error::busy(format!(
                "{confirmed} of the {needed} replicas of log {} confirmed its generation",
                self.inner.route.log
            )));
        }
        Ok(committed)
    }

    // Takes the snapshot whose bytes were written to this worker's replica
    // with `SegmentStore::write_snapshot_part`, unless it holds it already;
    // answers once a majority hold it. Its index must be committed.
    pub async fn commit_snapshot(&self, snapshot: &SnapshotMeta) -> Result<()> {
        let inner = &self.inner;
        {
            let progress = lock(&inner.progress);
            self.usable(&progress)?;
            if snapshot.index > progress.committed {
                return Err(Error::invalid(format!(
                    "a snapshot of log {} at index {} is past its committed index {}",
                    inner.route.log, snapshot.index, progress.committed
                )));
            }
        }

        let expected = lock(&inner.store).generation_at(snapshot.index);
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(Error::invalid(format!(
                "a snapshot of log {} names the wrong generation for index {}",
                inner.route.log, snapshot.index
            )));
        }

        self.finish_local(snapshot, None).await?;
        let kept = self
            .until(Instant::now() + SNAPSHOT_TIMEOUT, |progress| {
                self.is_kept(progress, snapshot.index)
            })
            .await?;
        if !kept {
            return Err(Error::busy(format!(
                "the snapshot of log {} at index {} hasn't reached a majority of the replicas yet",
                inner.route.log, snapshot.index
            )));
        }
        Ok(())
    }

    // The snapshots here that a majority holds, or a newer one, oldest first.
    pub fn kept_snapshots(&self) -> Vec<SnapshotMeta> {
        let progress = lock(&self.inner.progress);
        let store = lock(&self.inner.store);
        store
            .snapshots()
            .iter()
            .filter(|snapshot| self.is_kept(&progress, snapshot.index))
            .cloned()
            .collect()
    }

    // Whether a majority holds the snapshot at `index`, or a newer one.
    fn is_kept(&self, progress: &Progress, index: u64) -> bool {
        let holders = progress
            .replicas
            .values()
            .filter(|held| held.whole && held.snapshot >= index);
        index == 0 || holders.count() >= majority(self.inner.route.replicas.len())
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

            self.finish_local(snapshot, Some(snapshot.position()))
                .await?;
            {
                let mut progress = lock(&inner.progress);
                // A retry may have seeded the log meanwhile, and appends may
                // already follow its snapshot.
                if progress.last.is_none() {
                    progress.last = Some(snapshot.position());
                    progress.replicas.entry(inner.local).or_default().last = snapshot.index;
                }
            }

            self.recompute();
        }
        self.wait(snapshot.index, Instant::now() + ALIGN_TIMEOUT)
            .await
    }

    // Takes the snapshot whose parts this worker's replica already has,
    // unless an earlier try did.
    async fn finish_local(&self, snapshot: &SnapshotMeta, base: Option<Position>) -> Result<()> {
        let inner = &self.inner;
        let index = snapshot.index;
        let (routed, local) = (inner.route.routed(), inner.local);
        let request = self.install_request(
            snapshot,
            base,
            Part {
                offset: snapshot.size_bytes,
                data: Vec::new(),
                last: true,
            },
        );
        let reply = self
            .on_store(move |store| {
                if store.find_snapshot(index).is_some() {
                    return Ok(Reply::Installed {
                        snapshot: store.snapshot_index(),
                    });
                }
                replica::serve(store, routed, local, &request)
            })
            .await?;
        self.installed(local, &reply)
    }

    // Drops this replica's entries through `through`, as far as its oldest
    // snapshot, and answers the first index it keeps. The other replicas trim
    // with the next append they get.
    pub fn trim(&self, through: u64) -> Result<u64> {
        self.usable(&lock(&self.inner.progress))?;
        let first = lock(&self.inner.store).trim(through)?;
        self.inner.changed.send_replace(());
        Ok(first)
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
        Error::busy(format!(
            "log {} moved to generation {generation}",
            self.inner.route.log
        ))
    }

    // Ends this generation's work, since a replica refused it for a newer
    // one: whoever waits for a commit fails at once.
    fn fence(&self, generation: u64) -> Error {
        lock(&self.inner.progress).fenced = Some(generation);
        self.inner.changed.send_replace(());
        self.moved(generation)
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
        offload(move || work(&mut lock(&store))).await?
    }

    async fn send(&self, node: NodeId, request: Request) -> Result<Reply> {
        let inner = &self.inner;
        if node == inner.local {
            let routed = inner.route.routed();
            return self
                .on_store(move |store| replica::serve(store, routed, node, &request))
                .await;
        }
        send(&*inner.peers, node, request, REQUEST_TIMEOUT).await
    }

    async fn ask(
        &self,
        request: &Request,
        nodes: impl IntoIterator<Item = NodeId>,
        take: impl FnMut(NodeId, Result<Reply>) -> bool,
        grace: Duration,
    ) {
        ask(
            nodes,
            |node| {
                let (sequencer, request) = (self.clone(), request.clone());
                async move { sequencer.send(node, request).await }
            },
            take,
            grace,
        )
        .await;
    }

    // Claims the generation at the replicas and at those before the change. A
    // majority of each is enough to adopt from unless some are damaged, so a
    // lost worker's timeout doesn't hold the claim; a refusal ends it early
    // too.
    async fn claim(&self) -> ClaimAnswers<Claimed> {
        let route = &self.inner.route;
        let quorum = Quorum {
            replicas: route.replicas.clone(),
            previous: if skips_previous() {
                Vec::new()
            } else {
                route.previous.clone()
            },
        };
        let request = Request::Claim {
            log: route.log.clone(),
            generation: route.generation,
            reopen: route.reopen,
        };
        // What is adopted after a loss is final, so every replica gets its
        // chance to have more.
        let grace = if route.reopen {
            REQUEST_TIMEOUT
        } else {
            CLAIM_GRACE
        };
        let members = quorum.members();
        let mut claim = ClaimAnswers::new(quorum);
        self.ask(
            &request,
            members,
            |node, reply| {
                match reply {
                    Ok(Reply::Claimed(claimed)) if counts(&claimed) => {
                        claim.answered(node, claimed);
                    }
                    Ok(Reply::Claimed(claimed)) => claim.damaged(node, claimed),
                    Ok(Reply::Refused { generation }) => claim.refused(generation),
                    Ok(other) => claim.missed(node, &self.unexpected(node, &other)),
                    Err(error) => claim.missed(node, &error),
                }
                claim.is_decided()
            },
            grace,
        )
        .await;
        claim
    }

    // Copies the adopted log to this worker's replica: the entries after its
    // commit index, or if it lacks the entry before the log's first or is
    // damaged, the oldest whole snapshot and everything after the trim point.
    // Answers what is wrong with the snapshots, if none is whole.
    async fn copy_log(
        &self,
        claim: &ClaimAnswers<Claimed>,
        adopted: &Adopted,
        local: &Claimed,
    ) -> Result<Option<Error>> {
        let route = &self.inner.route;
        let Adopted { source, log, .. } = adopted;
        let source = *source;
        let lacked = log
            .base
            .filter(|base| local.damaged || !lock(&self.inner.store).holds(*base));
        let mut from = if local.damaged || lacked.is_some() {
            log.first()
        } else {
            log.first().max(local.committed + 1)
        };
        if lacked.is_some() {
            let mut damaged = Some(Error::corrupt(format!(
                "worker {source} trimmed log {} without a snapshot",
                route.log
            )));
            for snapshot in &log.snapshots {
                damaged = self.fetch_whole(claim, snapshot, lacked).await?;
                if damaged.is_none() {
                    break;
                }
            }

            if damaged.is_some() {
                return Ok(damaged);
            }
        }

        // An earlier copy may have started this replica over after a newer trim
        // point.
        from = from.max(lock(&self.inner.store).first());
        let through = log.last_index();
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
            self.append_adopted(prev, entries, adopted).await?;
            from = last + 1;
        }
        Ok(None)
    }

    // Appends entries of the log this generation adopts to this worker's
    // replica.
    async fn append_adopted(
        &self,
        prev: Option<Position>,
        entries: Vec<Entry>,
        adopted: &Adopted,
    ) -> Result<()> {
        let request = Request::Append {
            log: self.inner.route.log.clone(),
            generation: self.inner.route.generation,
            prev,
            entries,
            committed: 0,
            end: adopted.log.last_index(),
            first: 1,
            snapshot: adopted.snapshot,
        };
        match self.send(self.inner.local, request).await? {
            Reply::Appended { .. } => Ok(()),
            other => Err(self.unexpected(self.inner.local, &other)),
        }
    }

    // Copies the newest snapshot from a replica that holds it, unless this
    // worker's does, since a majority may have been told to rely on it.
    // Answers what is wrong with the copies that there are, if none is whole.
    async fn copy_snapshot(
        &self,
        claim: &ClaimAnswers<Claimed>,
        adopted: &Adopted,
    ) -> Result<Option<Error>> {
        if lock(&self.inner.store).snapshot_index() >= adopted.snapshot {
            return Ok(None);
        }

        let newest = claim
            .whole()
            .filter_map(|(_, claimed)| claimed.snapshots.last())
            .find(|snapshot| snapshot.index == adopted.snapshot)
            .ok_or_else(|| Error::internal("no replica has the snapshot that a claim adopted"))?;
        self.fetch_whole(claim, newest, None).await
    }

    // Copies a snapshot from the first replica whose copy is whole. Answers what
    // is wrong with the copies that there are, if none is.
    async fn fetch_whole(
        &self,
        claim: &ClaimAnswers<Claimed>,
        snapshot: &SnapshotMeta,
        base: Option<Position>,
    ) -> Result<Option<Error>> {
        let mut damaged = None;
        let mut unanswered = None;
        for (source, claimed) in claim.whole() {
            if !claimed.snapshots.contains(snapshot) {
                continue;
            }

            match self.fetch_snapshot(source, snapshot, base).await {
                Ok(()) => return Ok(None),
                Err(error)
                    if matches!(
                        error.category(),
                        Category::NotFound | Category::InvalidInput | Category::Internal
                    ) =>
                {
                    damaged = Some(error);
                }
                Err(error) => unanswered = Some(error),
            }
        }
        unanswered.map_or(Ok(damaged), Err)
    }

    async fn fetch_snapshot(
        &self,
        source: NodeId,
        snapshot: &SnapshotMeta,
        base: Option<Position>,
    ) -> Result<()> {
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

            let part = Part { offset, data, last };
            self.install_part(self.inner.local, snapshot, base, part)
                .await?;
            if last {
                return Ok(());
            }

            offset += size;
        }
    }

    // Sends this worker's snapshot to `node` in parts. With a `base`, a
    // replica that lacks the entry there starts its log over after it.
    async fn install(
        &self,
        node: NodeId,
        snapshot: &SnapshotMeta,
        base: Option<Position>,
    ) -> Result<()> {
        let index = snapshot.index;
        let mut offset = 0;
        loop {
            let data = self
                .on_store(move |store| store.read_snapshot_part(index, offset))
                .await?;
            let size = len_u64(data.len());
            let last = offset + size >= snapshot.size_bytes;
            let part = Part { offset, data, last };
            self.install_part(node, snapshot, base, part).await?;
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
        base: Option<Position>,
        part: Part,
    ) -> Result<()> {
        let request = self.install_request(snapshot, base, part);
        let reply = self.send(node, request).await?;
        self.installed(node, &reply)
    }

    fn install_request(
        &self,
        snapshot: &SnapshotMeta,
        base: Option<Position>,
        part: Part,
    ) -> Request {
        let route = &self.inner.route;
        Request::Install {
            log: route.log.clone(),
            generation: route.generation,
            snapshot: snapshot.clone(),
            base,
            keep: self.inner.keep_snapshots.load(Ordering::Relaxed),
            offset: part.offset,
            data: part.data,
            last: part.last,
        }
    }

    // Takes a replica's answer to a part of a snapshot.
    fn installed(&self, node: NodeId, reply: &Reply) -> Result<()> {
        let Reply::Installed { snapshot } = reply else {
            return Err(self.unexpected(node, reply));
        };
        lock(&self.inner.progress)
            .replicas
            .entry(node)
            .or_default()
            .snapshot = *snapshot;
        self.inner.changed.send_replace(());
        Ok(())
    }

    // Keeps one replica up to date, its snapshots in a task of their own, so
    // that a large one doesn't hold up entries.
    fn replicate(&self, follower: Follower) {
        let inner = Arc::downgrade(&self.inner);
        let changed = self.inner.changed.subscribe();
        let snapshots = snapshot_sender(Weak::clone(&inner), changed.clone(), follower.node);
        let entries = replicator(inner, changed, follower);
        lock(&self.inner.tasks).extend([
            tokio::spawn(entries).abort_handle(),
            tokio::spawn(snapshots).abort_handle(),
        ]);
    }

    // Raises the commit index to what a majority holds, after a change of what
    // a replica holds.
    fn recompute(&self) {
        if self.raise_committed() {
            self.tell_committed();
        }

        self.inner.changed.send_replace(());
    }

    fn raise_committed(&self) -> bool {
        let replicas = &self.inner.route.replicas;
        let mut progress = lock(&self.inner.progress);
        let mut matched: Vec<u64> = replicas
            .iter()
            .map(|node| {
                progress
                    .replicas
                    .get(node)
                    .filter(|held| held.whole)
                    .map_or(0, |held| held.last)
            })
            .collect();
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let reach = matched
            .get(acknowledging(replicas.len()) - 1)
            .copied()
            .unwrap_or_default();
        // Part of the adopted log on a majority is not yet safe from a later
        // claim, which may adopt a log without it.
        let raised = reach > progress.committed && reach >= progress.end;
        if raised {
            progress.committed = reach;
        }
        raised
    }

    // Tells this worker's replica the commit index.
    fn tell_committed(&self) {
        let committed = lock(&self.inner.progress).known_committed();
        lock(&self.inner.store).observe_commit(committed);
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
                progress.known_committed(),
                progress.end,
            )
        };
        let (first, snapshot) = {
            let store = lock(&self.inner.store);
            (store.first(), store.snapshot_index())
        };
        if follower.whole
            && follower.next > last
            && follower.committed >= committed
            && follower.first >= first
        {
            return Ok(false);
        }

        let next = follower.next;
        let batch = self
            .on_store(move |store| Tail::read(store, next, last))
            .await?;
        let is_empty = batch.entries.is_empty();
        let request = Request::Append {
            log: route.log.clone(),
            generation: route.generation,
            prev: batch.prev,
            entries: batch.entries,
            committed,
            end,
            first,
            snapshot,
        };
        match self.send(follower.node, request).await? {
            Reply::Appended {
                through,
                snapshot,
                whole,
            } => {
                follower.whole = whole;
                follower.committed = committed;
                follower.first = first;
                follower.next = through + 1;
                let held = Held {
                    last: through,
                    snapshot,
                    whole,
                };
                let before = lock(&self.inner.progress)
                    .replicas
                    .insert(follower.node, held);
                // A damaged replica that says the same again waits for a
                // snapshot, and must not wake its own replicator.
                if before != Some(held) {
                    self.recompute();
                }

                return Ok(whole || !is_empty);
            }
            Reply::Diverged {
                last,
                committed,
                log_generation,
                damaged,
            } => {
                {
                    let mut progress = lock(&self.inner.progress);
                    progress.replicas.remove(&follower.node);
                    if damaged {
                        progress.damaged.insert(follower.node);
                    }
                }

                // It lacks even what is before this worker's first entry.
                if let Some(oldest) = batch.oldest {
                    self.install(follower.node, &oldest, batch.prev).await?;
                    return Ok(true);
                }

                follower.next = if damaged {
                    1
                } else if log_generation == route.generation {
                    last.map_or(1, |last| last.index + 1)
                } else {
                    committed + 1
                };
            }
            other => return Err(self.unexpected(follower.node, &other)),
        }
        Ok(true)
    }

    // Sends one replica the oldest snapshot that it lacks and has the entries
    // of, and answers whether there was one.
    async fn send_snapshot(&self, node: NodeId) -> Result<bool> {
        let held = {
            let progress = lock(&self.inner.progress);
            self.usable(&progress)?;
            progress.replicas.get(&node).copied().unwrap_or_default()
        };
        let lacked = lock(&self.inner.store)
            .snapshots()
            .iter()
            .find(|snapshot| (held.snapshot + 1..=held.last).contains(&snapshot.index))
            .cloned();
        let Some(snapshot) = lacked else {
            return Ok(false);
        };

        self.install(node, &snapshot, None).await?;
        let taken = lock(&self.inner.progress)
            .replicas
            .get(&node)
            .is_some_and(|held| held.snapshot >= snapshot.index);
        if !taken {
            return Err(Error::busy(format!(
                "worker {node} lacks the entries of the snapshot at index {}",
                snapshot.index
            )));
        }
        Ok(true)
    }

    // Waits for a replica's next turn after this one, which sent it something
    // or nothing or failed, and answers whether there is one. A change since
    // `changed` was last marked, before the turn, starts the next at once.
    async fn rest(
        self,
        sent: Result<bool>,
        changed: &mut watch::Receiver<()>,
        retry: &mut Backoff,
    ) -> bool {
        match sent {
            Ok(true) => retry.reset(),
            Ok(false) => {
                drop(self);
                return changed.changed().await.is_ok();
            }
            Err(_) => {
                if self.usable(&lock(&self.inner.progress)).is_err() {
                    return false;
                }

                drop(self);
                time::sleep(retry.next()).await;
            }
        }
        true
    }
}

// Part of a snapshot on its way.
struct Part {
    offset: u64,

    data: Vec<u8>,

    last: bool,
}

// A replica as its replicator knows it.
struct Follower {
    node: NodeId,

    // The index it takes next.
    next: u64,

    // Whether its log is this generation's; until then an empty append is
    // sent too.
    whole: bool,

    // The commit index and the first index it was last sent.
    committed: u64,

    first: u64,
}

// The entries that a replica gets next, at most a message of them, which
// follow `prev`.
struct Tail {
    prev: Option<Position>,

    entries: Vec<Entry>,

    // The oldest snapshot, when the entries start at the trim point.
    oldest: Option<SnapshotMeta>,
}

impl Tail {
    fn read(store: &SegmentStore, next: u64, last: u64) -> Result<Self> {
        let first = store.first();
        let from = next.max(first);
        let prev = store.position_at(from - 1);
        if from > 1 && prev.is_none() {
            return Err(Error::busy(format!(
                "a replica holds entry {}, which this worker lacks",
                from - 1
            )));
        }
        Ok(Self {
            prev,
            entries: store.read(from, last, MAX_MESSAGE_ENTRIES, MAX_MESSAGE_DATA_BYTES)?,
            oldest: store
                .snapshots()
                .first()
                .filter(|_| from == first && first > 1)
                .cloned(),
        })
    }
}

// Sends one replica the entries it lacks, in order, with the commit index and
// the trim point, until the sequencer stops.
async fn replicator(inner: Weak<Inner>, mut changed: watch::Receiver<()>, mut follower: Follower) {
    let mut retry = Backoff::new(RETRY_DELAY, MAX_RETRY_DELAY);
    while let Some(inner) = inner.upgrade() {
        changed.mark_unchanged();
        let sequencer = Sequencer { inner };
        let sent = sequencer.advance(&mut follower).await;
        if !sequencer.rest(sent, &mut changed, &mut retry).await {
            return;
        }
    }
}

// Sends one replica the snapshots it lacks, until the sequencer stops.
async fn snapshot_sender(inner: Weak<Inner>, mut changed: watch::Receiver<()>, node: NodeId) {
    let mut retry = Backoff::new(RETRY_DELAY, MAX_RETRY_DELAY);
    while let Some(inner) = inner.upgrade() {
        changed.mark_unchanged();
        let sequencer = Sequencer { inner };
        let sent = sequencer.send_snapshot(node).await;
        if !sequencer.rest(sent, &mut changed, &mut retry).await {
            return;
        }
    }
}

#[cfg(test)]
mod tests;
