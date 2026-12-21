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
//   empty one after `IDLE`.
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
//   then committed.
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

use capsid_core::{len_u64, sync::lock};
use capsid_error::{Error, Result};
use capsid_model::NodeId;
use tokio::{
    sync::{Notify, mpsc, watch},
    task::AbortHandle,
    time::{self, Instant},
};

#[cfg(test)]
use crate::mutation::{Mutation, mutated};
use crate::{
    protocol::{Claimed, MAX_MESSAGE_DATA_BYTES, Reply, Request},
    replica::{self, Routed, read_part},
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

// How long a replicator waits for new entries before it sends the commit
// index alone.
const IDLE: Duration = Duration::from_millis(50);

// How long a replicator waits after a failed request, at first and at most.
const RETRY: Duration = Duration::from_millis(200);

const MAX_RETRY: Duration = Duration::from_secs(2);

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
}

impl Drop for Inner {
    fn drop(&mut self) {
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
    }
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
    // Claims the route's generation and aligns the replicas; answers where the
    // log of the generations before ends.
    pub async fn start(
        route: SegmentRoute,
        local: NodeId,
        store: Arc<Mutex<SegmentStore>>,
        peers: Arc<dyn Peers>,
    ) -> Result<(Self, u64)> {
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
        let end = adopted.last;
        let end_index = end.map_or(0, |end| end.index);
        let reply = sequencer.serve_local(&Request::Append {
            log: route.log.clone(),
            generation: route.generation,
            prev: end,
            entries: Vec::new(),
            committed: 0,
            end: end_index,
        })?;
        match reply {
            Reply::Appended { .. } => {}
            Reply::Refused { generation } => {
                return Err(Error::conflict(format!(
                    "log {} moved to generation {generation}",
                    route.log
                )));
            }
            other => {
                return Err(Error::internal(format!(
                    "aligning log {} to its adopted end answered {other:?}",
                    route.log
                )));
            }
        }

        {
            let mut progress = lock(&sequencer.inner.progress);
            progress.end = end_index;
            progress.last = end;
            progress.matched.insert(local, end_index);
        }

        for node in route.replicas.iter().filter(|node| **node != local) {
            let next = round
                .answers
                .get(node)
                .map_or(end_index + 1, |claimed| claimed.committed + 1);
            sequencer.replicate(*node, next);
        }

        sequencer.recompute();
        sequencer
            .wait(end_index, Instant::now() + ALIGN_TIMEOUT)
            .await?;
        Ok((sequencer, end_index))
    }

    pub fn route(&self) -> &SegmentRoute {
        &self.inner.route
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
        self.inner.wake.notify_waiters();
        self.inner.committed.send_modify(|_| {});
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
    ) -> Result<(T, u64, u64)> {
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
        let reply = {
            let mut store = lock(&inner.store);
            replica::serve(
                &mut store,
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
            )?
        };
        match reply {
            Reply::Appended { through } if through == last => {}
            Reply::Refused { generation } => {
                progress.fenced = Some(generation);
                return Err(fenced_error(&inner.route.log, generation));
            }
            other => {
                return Err(Error::internal(format!(
                    "this worker's replica of log {} answered {other:?} to an append",
                    inner.route.log
                )));
            }
        }

        progress.last = Some(Position {
            index: last,
            generation: inner.route.generation,
        });
        progress.matched.insert(inner.local, last);
        drop(progress);
        self.recompute();
        inner.wake.notify_waiters();
        Ok((value, first, last))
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
        let replies = self.ask_all(&request, &self.inner.route.replicas).await;
        let mut confirmed = 0;
        for reply in replies.values() {
            match reply {
                Ok(Reply::Confirmed) => confirmed += 1,
                Ok(Reply::Refused { generation }) => {
                    lock(&self.inner.progress).fenced = Some(*generation);
                    return Err(fenced_error(&self.inner.route.log, *generation));
                }
                _ => {}
            }
        }

        let needed = majority(self.inner.route.replicas.len());
        if confirmed < needed {
            return Err(Error::busy(format!(
                "{confirmed} of the {needed} replicas of log {} confirmed its generation",
                self.inner.route.log
            )));
        }
        Ok(committed)
    }

    // Takes the snapshot whose bytes were written to this worker's replica
    // with `SegmentStore::write_snapshot_part`, and sends it to every other
    // replica; answers once a majority hold it. Its index must be committed.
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

        let expected = lock(&self.inner.store).generation_at(snapshot.index);
        if expected.is_some_and(|generation| generation != snapshot.generation) {
            return Err(Error::invalid(format!(
                "a snapshot of log {} names the wrong generation for index {}",
                self.inner.route.log, snapshot.index
            )));
        }

        let reply = self.serve_local(&Request::Install {
            log: self.inner.route.log.clone(),
            generation: self.inner.route.generation,
            snapshot: snapshot.clone(),
            keep: self.inner.route.keep_snapshots,
            offset: snapshot.size_bytes,
            data: Vec::new(),
            last: true,
        })?;
        if let Reply::Refused { generation } = reply {
            return Err(fenced_error(&self.inner.route.log, generation));
        }
        self.distribute_snapshot(snapshot).await
    }

    // Starts an empty log after a snapshot whose bytes were written to this
    // worker's replica with `SegmentStore::write_snapshot_part`, as a copy of
    // another log does: the snapshot takes the place of every entry through
    // its index, which is then committed, and appends follow it. Answers once
    // a majority of the replicas hold it.
    pub async fn seed(&self, snapshot: &SnapshotMeta) -> Result<()> {
        let route = &self.inner.route;
        {
            let progress = lock(&self.inner.progress);
            self.usable(&progress)?;
            if progress.last.is_some() {
                return Err(Error::conflict(format!(
                    "log {} isn't empty, so a snapshot can't start it",
                    route.log
                )));
            }
        }

        if snapshot.generation != route.generation {
            return Err(Error::invalid(format!(
                "a snapshot that starts log {} names its generation, {}",
                route.log, route.generation
            )));
        }

        let reply = self.serve_local(&Request::Install {
            log: route.log.clone(),
            generation: route.generation,
            snapshot: snapshot.clone(),
            keep: route.keep_snapshots,
            offset: snapshot.size_bytes,
            data: Vec::new(),
            last: true,
        })?;
        if let Reply::Refused { generation } = reply {
            return Err(fenced_error(&route.log, generation));
        }

        self.distribute_snapshot(snapshot).await?;
        {
            let mut progress = lock(&self.inner.progress);
            progress.last = Some(Position {
                index: snapshot.index,
                generation: snapshot.generation,
            });
            progress.matched.insert(self.inner.local, snapshot.index);
            progress.committed = progress.committed.max(snapshot.index);
        }

        lock(&self.inner.store).observe_commit(snapshot.index);
        self.inner.committed.send_replace(snapshot.index);
        self.inner.wake.notify_waiters();
        Ok(())
    }

    // Sends the snapshot this worker's replica holds to every other replica,
    // and answers once a majority hold it.
    async fn distribute_snapshot(&self, snapshot: &SnapshotMeta) -> Result<()> {
        let others: Vec<NodeId> = self
            .inner
            .route
            .replicas
            .iter()
            .copied()
            .filter(|node| *node != self.inner.local)
            .collect();
        let (sent, mut results) = mpsc::unbounded_channel();
        for node in others {
            let sequencer = self.clone();
            let snapshot = snapshot.clone();
            let sent = sent.clone();
            tokio::spawn(async move {
                let result = sequencer.install(node, &snapshot).await;
                let _ = sent.send(result.is_ok());
            });
        }

        drop(sent);
        let needed = majority(self.inner.route.replicas.len());
        let mut held = 1;
        while held < needed {
            match results.recv().await {
                Some(true) => held += 1,
                Some(false) => {}
                None => break,
            }
        }

        if held < needed {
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
        let mut replies = self.ask_all(&request, &self.inner.route.replicas).await;
        match replies.remove(&self.inner.local) {
            Some(Ok(Reply::Trimmed { first })) => Ok(first),
            Some(Ok(Reply::Refused { generation })) => {
                lock(&self.inner.progress).fenced = Some(generation);
                Err(fenced_error(&self.inner.route.log, generation))
            }
            Some(Err(error)) => Err(error),
            _ => Err(Error::internal("this worker's replica didn't trim")),
        }
    }

    fn usable(&self, progress: &Progress) -> Result<()> {
        if let Some(generation) = progress.fenced {
            return Err(fenced_error(&self.inner.route.log, generation));
        }

        if progress.stopped {
            return Err(Error::busy(format!(
                "the sequencer of log {} at generation {} stopped",
                self.inner.route.log, self.inner.route.generation
            )));
        }
        Ok(())
    }

    fn serve_local(&self, request: &Request) -> Result<Reply> {
        let mut store = lock(&self.inner.store);
        replica::serve(
            &mut store,
            self.inner.route.routed(),
            self.inner.local,
            request,
        )
    }

    async fn send(&self, node: NodeId, request: Request) -> Result<Reply> {
        if node == self.inner.local {
            return self.serve_local(&request);
        }
        match time::timeout(REQUEST_TIMEOUT, self.inner.peers.send(node, request)).await {
            Ok(reply) => reply,
            Err(_) => Err(Error::timed_out(format!(
                "worker {node} didn't answer for log {} in time",
                self.inner.route.log
            ))),
        }
    }

    async fn ask_all(
        &self,
        request: &Request,
        nodes: &[NodeId],
    ) -> BTreeMap<NodeId, Result<Reply>> {
        self.ask_until(request, nodes, |_| false).await
    }

    // Asks every node and gathers their replies, until all have answered or
    // `CLAIM_GRACE` after `enough` held for the replies so far.
    async fn ask_until(
        &self,
        request: &Request,
        nodes: &[NodeId],
        enough: impl Fn(&BTreeMap<NodeId, Result<Reply>>) -> bool,
    ) -> BTreeMap<NodeId, Result<Reply>> {
        let (sent, mut replies) = mpsc::unbounded_channel();
        for node in nodes {
            let sequencer = self.clone();
            let request = request.clone();
            let sent = sent.clone();
            let node = *node;
            tokio::spawn(async move {
                let reply = sequencer.send(node, request).await;
                let _ = sent.send((node, reply));
            });
        }

        drop(sent);
        let mut answers = BTreeMap::new();
        let mut deadline = None;
        loop {
            let received = match deadline {
                Some(deadline) => match time::timeout_at(deadline, replies.recv()).await {
                    Ok(received) => received,
                    Err(_) => break,
                },
                None => replies.recv().await,
            };
            let Some((node, reply)) = received else {
                break;
            };
            answers.insert(node, reply);
            if deadline.is_none() && enough(&answers) {
                deadline = Some(Instant::now() + CLAIM_GRACE);
            }
        }
        answers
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
            replies
                .values()
                .any(|reply| matches!(reply, Ok(Reply::Refused { .. })))
                || claimed(&route.replicas, replies) && claimed(previous, replies)
        };
        let replies = self.ask_until(&request, &targets, enough).await;
        let mut round = ClaimRound {
            answers: BTreeMap::new(),
            refused: None,
            missed: BTreeMap::new(),
        };
        for (node, reply) in replies {
            match reply {
                Ok(Reply::Claimed(claimed)) => {
                    round.answers.insert(node, claimed);
                }
                Ok(Reply::Refused { generation }) => {
                    round.refused = Some(round.refused.unwrap_or_default().max(generation));
                }
                Ok(other) => {
                    round.missed.insert(node, format!("answered {other:?}"));
                }
                Err(error) => {
                    round.missed.insert(node, error.to_string());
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
            let reply = self
                .send(
                    source,
                    Request::Fetch {
                        log: route.log.clone(),
                        generation: route.generation,
                        from,
                    },
                )
                .await?;
            let Reply::Entries { entries } = reply else {
                return Err(Error::busy(format!(
                    "worker {source} answered {reply:?} to a fetch of log {}",
                    route.log
                )));
            };
            let entries: Vec<Entry> = entries
                .into_iter()
                .take_while(|entry| entry.index <= through)
                .collect();
            let Some(last) = entries.last().map(Entry::position) else {
                return Err(Error::busy(format!(
                    "worker {source} sent none of log {} from index {from}",
                    route.log
                )));
            };
            let prev = if from == 1 {
                None
            } else {
                let generation = lock(&self.inner.store).generation_at(from - 1);
                generation.map(|generation| Position {
                    index: from - 1,
                    generation,
                })
            };
            let reply = self.serve_local(&Request::Append {
                log: route.log.clone(),
                generation: route.generation,
                prev,
                entries,
                committed: 0,
                end: through,
            })?;
            if !matches!(reply, Reply::Appended { .. }) {
                return Err(Error::internal(format!(
                    "this worker's replica of log {} answered {reply:?} to a copy",
                    route.log
                )));
            }

            from = last.index + 1;
        }
        Ok(())
    }

    async fn fetch_snapshot(&self, source: NodeId, snapshot: &SnapshotMeta) -> Result<()> {
        let route = &self.inner.route;
        let mut offset = 0;
        loop {
            let reply = self
                .send(
                    source,
                    Request::FetchSnapshot {
                        log: route.log.clone(),
                        generation: route.generation,
                        index: snapshot.index,
                        offset,
                    },
                )
                .await?;
            let Reply::Snapshot { data, .. } = reply else {
                return Err(Error::busy(format!(
                    "worker {source} answered {reply:?} for the snapshot of log {}",
                    route.log
                )));
            };
            let size = len_u64(data.len());
            let last = offset + size >= snapshot.size_bytes;
            self.serve_local(&Request::Install {
                log: route.log.clone(),
                generation: route.generation,
                snapshot: snapshot.clone(),
                keep: route.keep_snapshots,
                offset,
                data,
                last,
            })?;
            if last {
                return Ok(());
            }

            if size == 0 {
                return Err(Error::busy(format!(
                    "worker {source} sent an empty part of the snapshot of log {}",
                    route.log
                )));
            }

            offset += size;
        }
    }

    // Sends this worker's snapshot to `node` in parts.
    async fn install(&self, node: NodeId, snapshot: &SnapshotMeta) -> Result<()> {
        let route = &self.inner.route;
        let path = lock(&self.inner.store).snapshot_path(snapshot.index);
        let mut offset = 0;
        loop {
            let data = read_part(&path, offset)?;
            let size = len_u64(data.len());
            let last = offset + size >= snapshot.size_bytes;
            let reply = self
                .send(
                    node,
                    Request::Install {
                        log: route.log.clone(),
                        generation: route.generation,
                        snapshot: snapshot.clone(),
                        keep: route.keep_snapshots,
                        offset,
                        data,
                        last,
                    },
                )
                .await?;
            match reply {
                Reply::Installed => {}
                Reply::Refused { generation } => {
                    lock(&self.inner.progress).fenced = Some(generation);
                    return Err(fenced_error(&route.log, generation));
                }
                other => {
                    return Err(Error::busy(format!(
                        "worker {node} answered {other:?} to a snapshot of log {}",
                        route.log
                    )));
                }
            }

            if last {
                return Ok(());
            }

            offset += size;
        }
    }

    fn replicate(&self, node: NodeId, next: u64) {
        let weak = Arc::downgrade(&self.inner);
        let task = tokio::spawn(replicator(weak, node, next));
        lock(&self.inner.tasks).push(task.abort_handle());
    }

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
            if reach <= progress.committed {
                return;
            }

            progress.committed = reach;
            reach
        };
        lock(&inner.store).observe_commit(committed);
        inner.committed.send_replace(committed);
    }
}

fn fenced_error(log: &str, generation: u64) -> Error {
    Error::conflict(format!("log {log} moved to generation {generation}"))
}

// Sends one replica the entries it lacks, in order, and the commit index,
// until the sequencer stops.
async fn replicator(inner: Weak<Inner>, node: NodeId, mut next: u64) {
    let mut sent_committed = 0;
    // Whether the replica answered an append at this generation, which
    // makes its log this generation's; until then an empty append is sent too.
    let mut aligned = false;
    let mut retry = RETRY;
    loop {
        let Some(strong) = inner.upgrade() else {
            return;
        };
        let sequencer = Sequencer { inner: strong };
        let (last, committed, end) = {
            let progress = lock(&sequencer.inner.progress);
            if progress.stopped || progress.fenced.is_some() {
                return;
            }
            (
                progress.last.map_or(0, |last| last.index),
                progress.committed,
                progress.end,
            )
        };

        if aligned && next > last && sent_committed >= committed {
            let _ = time::timeout(IDLE, sequencer.inner.wake.notified()).await;
            continue;
        }

        let route = sequencer.inner.route.clone();
        let read = {
            let store = lock(&sequencer.inner.store);
            if next < store.first() {
                Ok((None, Vec::new(), store.snapshot().cloned()))
            } else {
                let prev = if next <= 1 {
                    None
                } else {
                    store.generation_at(next - 1).map(|generation| Position {
                        index: next - 1,
                        generation,
                    })
                };
                store
                    .read(next, last, usize::MAX, MAX_MESSAGE_DATA_BYTES)
                    .map(|entries| (prev, entries, None))
            }
        };
        let Ok((prev, entries, behind)) = read else {
            drop(sequencer);
            time::sleep(retry).await;
            retry = (retry * 2).min(MAX_RETRY);
            continue;
        };

        if let Some(snapshot) = behind {
            if sequencer.install(node, &snapshot).await.is_ok() {
                next = snapshot.index + 1;
                retry = RETRY;
            } else {
                drop(sequencer);
                time::sleep(retry).await;
                retry = (retry * 2).min(MAX_RETRY);
            }

            continue;
        }

        if next > 1 && prev.is_none() {
            // This worker can't name the entry before `next`.
            drop(sequencer);
            time::sleep(retry).await;
            continue;
        }

        let request = Request::Append {
            log: route.log.clone(),
            generation: route.generation,
            prev,
            entries,
            committed,
            end,
        };
        let reply = sequencer.send(node, request).await;
        match reply {
            Ok(Reply::Appended { through }) => {
                retry = RETRY;
                aligned = true;
                sent_committed = committed;
                next = through + 1;
                {
                    let mut progress = lock(&sequencer.inner.progress);
                    let matched = progress.matched.entry(node).or_default();
                    *matched = (*matched).max(through);
                }

                sequencer.recompute();
            }
            Ok(Reply::Diverged {
                last,
                committed,
                log_generation,
            }) => {
                retry = RETRY;
                next = if log_generation == route.generation {
                    last.map_or(1, |last| last.index + 1)
                } else {
                    committed + 1
                };
            }
            Ok(Reply::Refused { generation }) => {
                lock(&sequencer.inner.progress).fenced = Some(generation);
                sequencer.inner.committed.send_modify(|_| {});
                return;
            }
            _ => {
                drop(sequencer);
                time::sleep(retry).await;
                retry = (retry * 2).min(MAX_RETRY);
            }
        }
    }
}

#[cfg(test)]
mod tests;
