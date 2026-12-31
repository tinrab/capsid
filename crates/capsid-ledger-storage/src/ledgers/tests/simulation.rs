// A simulation of a ledger on four workers, above the one of a shard's log:
// writers that retry, race for claims, split shards, are paused and go on with
// what they knew, and snapshot and trim, while a leader moves the sequencers and
// the replicas, and workers go down and come back from their files. The network
// delays every message and loses some, and the clock is paused, so a seed always
// plays the same schedule.
//
// It checks what a shard promises a writer: that an acknowledged entry stays at
// its index, that no write lands twice however often it is retried, that no
// write goes in under an epoch that isn't the shard's, that one which was said
// not to be done never turns up, and that `tail` covers everything that was
// acknowledged before. And what a split promises: that nothing comes after an
// end, that a shard takes entries only once its parent ended and named it, that an
// end names only shards that were made for it, and that one which followed another
// ends only once it no longer needs it. And that a named reader finds every entry
// that it hasn't read. Each rule that `crate::mutation` weakens
// must make it fail.

use std::{mem, path::Path};

use capsid_core::{random::Rng, uuid::Uuid};
use capsid_model::ledger::{
    Append, AppendOutcome, Cause, DEDUPE_WINDOW_MS, Done, End, FollowedShard, ListedShard, Parent,
    ReadFrom, ReadOutcome, ReadRequest, ShardPage, ShardState, Tail, TailOutcome, WriteFailure,
};
use tokio::runtime;

use super::*;
use crate::mutation::{self, Mutation};

const WORKERS: u128 = 4;

const WRITERS: u128 = 4;

const MAX_SHARDS: usize = 9;

const SEEDS: u64 = 24;

// How long each seed runs with faults, then without.
const FAULTS_TIMEOUT: Duration = Duration::from_secs(150);

const RECOVERY_TIMEOUT: Duration = Duration::from_secs(20);

// How long a writer waits for one answer.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(3);

// Until when a writer may ask again without the index it expects, with some
// time for the way.
const RETRY_TIMEOUT: Duration = Duration::from_millis(DEDUPE_WINDOW_MS - 5_000);

struct Worker {
    root: StateRoot,

    // None while it is down.
    ledgers: Option<Ledgers>,

    // How often it came up, so that what an earlier life sent goes nowhere.
    life: u64,

    // The newest version of the leader's word that it has.
    routed: u64,
}

#[derive(Debug, Default)]
struct Stats {
    acknowledged: usize,

    denied: usize,

    unknown: usize,

    retried: usize,

    moves: usize,

    trims: usize,

    epochs: u64,

    ends: usize,
}

struct Read {
    header: EntryHeader,

    data: Vec<u8>,
}

// One shard, and what is known of it.
struct Watched {
    route: ShardRoute,

    // Of the leader's row.
    version: u64,

    // The sequencer before the last move, which some calls still go to.
    before: Option<NodeId>,

    claimed: bool,

    // What readers saw, by index, from the first one that is left.
    log: BTreeMap<u64, Read>,

    first: u64,

    // The writes that were answered, by index, with their epoch.
    acknowledged: BTreeMap<u64, (RequestId, u64)>,

    // At the end, whether it has a snapshot, and whether it refused an entry since
    // its parent didn't name it.
    saved: bool,

    unopened: bool,
}

impl Watched {
    fn new(fixture: &ShardRoute, number: u32, parent: Option<Parent>) -> Self {
        Self {
            route: ShardRoute {
                id: ShardId::from_uuid(Uuid::from_u128(1 + u128::from(number))),
                number,
                parent,
                generation: 0,
                sequencer: None,
                replicas: Vec::new(),
                ..fixture.clone()
            },
            version: 0,
            before: None,
            claimed: false,
            log: BTreeMap::new(),
            first: 1,
            acknowledged: BTreeMap::new(),
            saved: false,
            unopened: false,
        }
    }

    // What the leader tells the workers that follow the ledger.
    fn row(&self) -> FollowedShard {
        let route = &self.route;
        FollowedShard {
            id: route.id,
            listed: ListedShard {
                shard: route.number,
                version: self.version,
                state: ShardState::Active,
                note: None,
                parent: route.parent,
                writable: (route.parent.is_none() || route.opened) && route.ended.is_none(),
                ended: route.ended.clone(),
                epoch: route.epoch,
                holder: None,
                snapshot: None,
            },
            generation: route.generation,
            sequencer: route.sequencer,
        }
    }

    fn end(&self) -> Option<&EntryHeader> {
        self.log
            .values()
            .map(|read| &read.header)
            .find(|header| header.kind == EntryKind::End)
    }
}

struct World {
    rng: Rng,

    faults: bool,

    // The percent of messages lost while there are faults.
    loss: u64,

    workers: BTreeMap<NodeId, Worker>,

    terms: LedgerTerms,

    fixture: ShardRoute,

    // By their numbers.
    shards: Vec<Watched>,

    // Of the leader's word to the workers.
    version: u64,

    requests: u128,

    // How far the named reader said that it is in each shard.
    read: BTreeMap<ShardId, u64>,

    // The writes that were said not to be done.
    denied: BTreeMap<RequestId, String>,

    violations: Vec<String>,

    stats: Stats,
}

type Shared = Arc<Mutex<World>>;

// A write that its writer sends until it knows what came of it.
struct Write {
    request: RequestId,

    expect_next: Option<u64>,

    // One of its tries may have done it.
    maybe: bool,
}

impl World {
    fn shard(&mut self, number: u32) -> &mut Watched {
        &mut self.shards[number as usize]
    }

    fn numbers(&self) -> impl Iterator<Item = u32> + use<> {
        (0..).take(self.shards.len())
    }

    fn violation(&mut self, message: String) {
        self.violations.push(message);
    }

    fn lost(&mut self) -> bool {
        let loss = self.loss;
        self.faults && self.rng.chance(loss)
    }

    fn request(&mut self) -> RequestId {
        self.requests += 1;
        RequestId::from_uuid(Uuid::from_u128(self.requests))
    }

    fn alive(&self, node: NodeId, life: u64) -> bool {
        self.workers
            .get(&node)
            .is_some_and(|worker| worker.life == life && worker.ledgers.is_some())
    }

    // A live worker, and what it runs.
    fn any_worker(&mut self) -> Option<(NodeId, Ledgers)> {
        let up: Vec<(NodeId, Ledgers)> = self
            .workers
            .iter()
            .filter_map(|(node, worker)| Some((*node, worker.ledgers.clone()?)))
            .collect();
        let pick = self.rng.index(up.len());
        up.get(pick).cloned()
    }

    fn any_shard(&mut self) -> u32 {
        let pick = self.rng.index(self.shards.len());
        self.numbers().nth(pick).unwrap_or_default()
    }

    fn acknowledge(&mut self, shard: u32, write: &Write, index: u64, epoch: u64) -> Ended {
        self.stats.acknowledged += 1;
        if write.expect_next.is_some_and(|expected| expected != index) {
            self.violation(format!(
                "a write that expected {:?} is at {index}",
                write.expect_next
            ));
        }

        let written = (write.request, epoch);
        let other = self.shard(shard).acknowledged.insert(index, written);
        if other.is_some_and(|other| other != written) {
            self.violation(format!("index {index} was acknowledged to two writes"));
        }
        Ended::Done { index, epoch }
    }

    // How long a writer waits before it tries again, or how its write ended.
    fn again(
        &mut self,
        write: &Write,
        failure: Box<WriteFailure>,
        left: Duration,
    ) -> Result<Duration, Ended> {
        let Write { request, maybe, .. } = *write;
        // What the shard's state refuses was looked for first.
        let refused = failure.done == Done::No && failure.cause.is_some();
        let enough = self.rng.chance(10);
        if refused || (enough && !maybe) {
            self.stats.denied += 1;
            self.denied.insert(request, failure.reason.clone());
            return Err(Ended::Denied(failure));
        }

        let wait = if self.faults && self.rng.chance(10) {
            self.rng.millis(10_000, 90_000)
        } else {
            self.rng.millis(20, 1_000)
        };
        if enough || wait > left || failure.cause == Some(Cause::Trimmed) {
            self.stats.unknown += 1;
            return Err(Ended::Unknown);
        }

        self.stats.retried += 1;
        Ok(wait)
    }

    // Checks an entry that a reader saw against everything known so far.
    fn see(&mut self, number: u32, header: EntryHeader, data: Vec<u8>) {
        let index = header.index;
        if let Some(read) = self.shard(number).log.get(&index) {
            if read.header != header || read.data != data {
                self.violation(format!("index {index} was read with two contents"));
            }
            return;
        }

        let named = String::from_utf8_lossy(&data).into_owned();
        if header.kind == EntryKind::Data && named != body(number, header.epoch) {
            self.violation(format!(
                "a write to {named} is at index {index} of shard {number}, in epoch {}",
                header.epoch
            ));
        }

        for successor in &header.successors {
            let made = Some(Parent {
                shard: number,
                epoch: header.epoch - 1,
            });
            if self.shard(*successor).route.parent != made {
                self.violation(format!(
                    "shard {number} ended with {successor}, which wasn't made for that"
                ));
            }
        }
        self.shard(number).log.insert(index, Read { header, data });
    }

    // What only shows once everything was read.
    fn finish(&mut self) {
        let mut violations = Vec::new();
        let mut places: BTreeMap<RequestId, (u32, u64)> = BTreeMap::new();
        for (number, shard) in self.numbers().zip(&self.shards) {
            for (index, read) in &shard.log {
                let request = read.header.request_id;
                if let Some(other) = places.insert(request, (number, *index)) {
                    violations.push(format!("one write is at {other:?} and {number}/{index}"));
                }

                if let Some(reason) = self.denied.get(&request) {
                    violations.push(format!(
                        "a write that was said not to be done is at {number}/{index}: {reason}"
                    ));
                }
            }
            violations.extend(shard.broken_order());
            if let Some(parent) = shard.route.parent {
                let named = self.shards[parent.shard as usize]
                    .end()
                    .filter(|end| end.successors.contains(&number));
                violations.extend(shard.broken_split(named));
            }
        }
        self.violations.extend(violations);
    }
}

impl Watched {
    fn broken_order(&self) -> Vec<String> {
        let number = self.route.number;
        let mut violations = Vec::new();
        for (index, (request, epoch)) in self.acknowledged.range(self.first..) {
            let held = self.log.get(index);
            if held.is_none_or(|read| {
                (read.header.request_id, read.header.epoch) != (*request, *epoch)
            }) {
                violations.push(format!("acknowledged entry {number}/{index} is gone"));
            }
        }

        let mut last: Option<&EntryHeader> = None;
        for (index, Read { header, .. }) in &self.log {
            if let Some((request, _)) = self.acknowledged.get(index)
                && *request != header.request_id
            {
                violations.push(format!(
                    "{number}/{index} was acknowledged to another write"
                ));
            }

            if let Some(last) = last.filter(|last| last.index + 1 == *index) {
                let step = u64::from(header.kind != EntryKind::Data);
                if header.epoch != last.epoch + step {
                    violations.push(format!(
                        "{number}/{index} has epoch {} after {}",
                        header.epoch, last.epoch
                    ));
                }

                if header.committed_at < last.committed_at {
                    violations.push(format!("the time goes back at {number}/{index}"));
                }

                if last.kind == EntryKind::End {
                    violations.push(format!("{number}/{index} comes after the shard's end"));
                }
            }
            last = Some(header);
        }
        violations
    }

    // `named` is the end of the shard's parent that names it.
    fn broken_split(&self, named: Option<&EntryHeader>) -> Vec<String> {
        let number = self.route.number;
        let mut violations = Vec::new();
        let first = self
            .log
            .values()
            .map(|read| &read.header)
            .find(|header| header.kind == EntryKind::Data);
        let early = match (first, named) {
            (Some(first), Some(end)) => first.committed_at < end.committed_at,
            (first, None) => first.is_some() || self.saved,
            (None, Some(_)) => false,
        };
        if early {
            violations.push(format!(
                "shard {number} took entries before its parent ended"
            ));
        }

        if self.unopened && named.is_some() {
            violations.push(format!(
                "shard {number} takes nothing though its parent ended"
            ));
        }

        if self.end().is_some() && !self.saved {
            violations.push(format!("shard {number} ended and still needs its parent"));
        }
        violations
    }
}

#[derive(Clone)]
struct Net {
    world: Shared,

    from: NodeId,

    life: u64,
}

impl Net {
    // Finds the worker that a message reaches, after the time it takes.
    async fn reach(&self, node: NodeId) -> Result<(Ledgers, u64), Error> {
        let delay = lock(&self.world).rng.millis(0, 10);
        time::sleep(delay).await;
        let mut world = lock(&self.world);
        if world.lost() || !world.alive(self.from, self.life) {
            return Err(Error::busy("the request was lost"));
        }

        let worker = world.workers.get(&node);
        worker
            .and_then(|worker| Some((worker.ledgers.clone()?, worker.life)))
            .ok_or_else(|| Error::busy("the worker is down"))
    }

    // Whether the answer of `node`, as it was at `life`, comes back.
    async fn comes_back(&self, node: NodeId, life: u64) -> bool {
        let delay = lock(&self.world).rng.millis(0, 10);
        time::sleep(delay).await;
        let mut world = lock(&self.world);
        !world.lost() && world.alive(self.from, self.life) && world.alive(node, life)
    }
}

impl Peers<Request, Reply> for Net {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move {
            let (target, life) = self.reach(node).await?;
            let reply = target.serve(self.from, request).await?;
            if !self.comes_back(node, life).await {
                return Err(Error::busy("the reply was lost"));
            }
            Ok(reply)
        })
    }
}

impl LedgerAuthority for Net {
    fn key(&self, shard: ShardId) -> Asking<'_, SealingKey> {
        key(shard)
    }

    fn floor(&self, shard: ShardId) -> Asking<'_, Option<u64>> {
        Box::pin(async move {
            let delay = lock(&self.world).rng.millis(0, 20);
            time::sleep(delay).await;
            let mut world = lock(&self.world);
            if world.lost() || !world.alive(self.from, self.life) {
                return Err(Error::busy("the leader didn't answer"));
            }
            Ok(Some(world.read.get(&shard).copied().unwrap_or_default()))
        })
    }
}

impl Sequencers for Net {
    fn ask(&self, node: NodeId, ask: Ask, bodies: Bodies) -> Telling<'_> {
        Box::pin(async move {
            let (target, life) = self.reach(node).await?;
            let told = target.answer(self.from, ask, bodies).await;
            if !self.comes_back(node, life).await {
                return Err(Error::timed_out("the answer was lost"));
            }
            told
        })
    }
}

fn failed(category: Category, reason: &str) -> Box<WriteFailure> {
    Box::new(WriteFailure::new(category, reason.to_owned()))
}

// What a data entry says of the shard and the epoch it is meant for.
fn body(shard: u32, epoch: u64) -> String {
    format!("{shard}:{epoch}")
}

// A call from a sandbox to a shard: through another worker, or to the sequencer
// that it knows, at times the one before the last move.
async fn ask(
    world: &Shared,
    number: u32,
    call: Call,
    bodies: Bodies,
) -> Result<(Answer, Bodies), Box<WriteFailure>> {
    let delay = lock(world).rng.millis(0, 20);
    time::sleep(delay).await;
    let busy = |reason| failed(Category::Busy, reason);
    let (ledgers, node, life, ledger, direct) = {
        let mut world = lock(world);
        if world.lost() {
            return Err(busy("the call was lost"));
        }

        let ledger = world.terms.ledger;
        let direct = world.rng.chance(50);
        let node = if direct {
            let old = world.rng.chance(20);
            let shard = world.shard(number);
            if old {
                shard.before
            } else {
                shard.route.sequencer
            }
        } else {
            world.any_worker().map(|(node, _)| node)
        };
        let id = world.shard(number).route.id;
        node.and_then(|node| {
            let worker = world.workers.get(&node)?;
            let direct = direct.then_some(id);
            Some((worker.ledgers.clone()?, node, worker.life, ledger, direct))
        })
        .ok_or_else(|| busy("the worker is down"))?
    };
    let unknown = |reason| failed(Category::TimedOut, reason);
    let answering = async {
        match direct {
            Some(shard) => ledgers.call(node, shard, call, bodies).await,
            None => ledgers.send(ledger, number, call, bodies).await,
        }
    };
    let answer = time::timeout(ANSWER_TIMEOUT, answering)
        .await
        .map_err(|_elapsed| unknown("no answer in time"))?;
    let delay = lock(world).rng.millis(0, 20);
    time::sleep(delay).await;
    let mut world = lock(world);
    if world.lost() || !world.alive(node, life) {
        return Err(unknown("the answer was lost"));
    }

    match answer {
        Ok((Answer::Failed(failure), _)) => Err(failure),
        Ok(answer) => Ok(answer),
        Err(error) => Err(failed(error.category(), &error.to_string())),
    }
}

// The newest index and epoch that a writer of the shard was told.
fn newest(world: &mut World, number: u32) -> (u64, u64) {
    let newest = world.shard(number).acknowledged.last_key_value();
    newest.map_or((0, 0), |(index, (_, epoch))| (*index, *epoch))
}

// A tail covers what was acknowledged before anybody asked for it.
fn check_tail(world: &mut World, number: u32, (index, epoch): (u64, u64), tail: &Tail) {
    if tail.next <= index || tail.epoch < epoch {
        world.violation(format!(
            "a tail of shard {number} at {} and epoch {} came after index {index} and epoch {epoch}",
            tail.next, tail.epoch
        ));
    }

    if tail
        .ended
        .as_ref()
        .is_some_and(|end| end.index + 1 != tail.next)
    {
        world.violation(format!("shard {number} goes on after its end: {tail:?}"));
    }

    let holder = tail.holder.as_ref();
    if holder.is_some_and(|holder| holder.data != Some(holder_data(holder.writer))) {
        world.violation(format!("a tail names {holder:?} with another's data"));
    }
}

async fn tail(world: &Shared, number: u32) -> Option<Tail> {
    let known = newest(&mut lock(world), number);
    let Ok((Answer::Tail(tail), _)) = ask(world, number, Call::Tail, Vec::new()).await else {
        return None;
    };
    check_tail(&mut lock(world), number, known, &tail);
    Some(tail)
}

// The same of all shards at once, through any worker.
async fn tails(world: &Shared) {
    let (ledgers, ledger, known) = {
        let mut world = lock(world);
        let known: BTreeMap<u32, (u64, u64)> = world
            .numbers()
            .map(|number| (number, newest(&mut world, number)))
            .collect();
        let Some((_, ledgers)) = world.any_worker() else {
            return;
        };
        (ledgers, world.terms.ledger, known)
    };
    let numbers: Vec<u32> = known.keys().copied().collect();
    let Ok(tails) = ledgers.tails(ledger, &numbers).await else {
        return;
    };
    for tail in tails {
        if let TailOutcome::Tail(found) = tail.outcome {
            check_tail(&mut lock(world), tail.shard, known[&tail.shard], &found);
        }
    }
}

// What each writer says of itself in its claims.
fn holder_data(writer: Writer) -> String {
    format!("{writer:?}")
}

// How a write ended for its writer.
enum Ended {
    Done { index: u64, epoch: u64 },

    // Not in the shard, and why.
    Denied(Box<WriteFailure>),

    Unknown,
}

// Sends a claim, a release, or an end until it is answered, or its writer has
// enough.
async fn turn(world: &Shared, number: u32, call: Call, body: Option<String>) -> Ended {
    let (request, expect_next) = match &call {
        Call::Claim {
            request_id,
            expect_next,
            ..
        }
        | Call::End {
            request_id,
            expect_next,
            ..
        } => (*request_id, *expect_next),
        Call::Release { request_id, .. } => (*request_id, None),
        _ => return Ended::Unknown,
    };
    let mut write = Write {
        request,
        expect_next,
        maybe: false,
    };
    let bodies: Bodies = body.into_iter().map(String::into_bytes).collect();
    let started = Instant::now();
    loop {
        let failure = match ask(world, number, call.clone(), bodies.clone()).await {
            Ok((Answer::Claimed(Claimed { index, epoch, .. }), _)) => {
                return lock(world).acknowledge(number, &write, index, epoch);
            }
            Ok(_) => return Ended::Unknown,
            Err(failure) => failure,
        };
        write.maybe |= failure.done == Done::Unknown;
        let limit = expect_next.map_or(RETRY_TIMEOUT, |_| Duration::MAX);
        let left = limit.saturating_sub(started.elapsed());
        let next = lock(world).again(&write, failure, left);
        match next {
            Ok(wait) => time::sleep(wait).await,
            Err(ended) => return ended,
        }
    }
}

// Appends entries in their order until all of them are answered, or their writer
// has enough of one, and answers how each of those ended.
async fn append(
    world: &Shared,
    number: u32,
    writer: Writer,
    epoch: Option<u64>,
    mut writes: Vec<Write>,
) -> Vec<Ended> {
    let data = body(number, epoch.unwrap_or_default()).into_bytes();
    let started = Instant::now();
    let placed = writes.iter().all(|write| write.expect_next.is_some());
    let limit = if placed { Duration::MAX } else { RETRY_TIMEOUT };
    let mut ended = Vec::new();
    while !writes.is_empty() {
        let appends = writes
            .iter()
            .map(|write| Append {
                request_id: write.request,
                epoch,
                expect_next: write.expect_next,
            })
            .collect();
        let call = Call::Append { writer, appends };
        let bodies = vec![data.clone(); writes.len()];
        let mut failure = None;
        match ask(world, number, call, bodies).await {
            Ok((Answer::Appended { outcomes }, _)) => {
                let mut left = Vec::new();
                for (mut write, outcome) in writes.into_iter().zip(outcomes) {
                    match outcome {
                        AppendOutcome::Appended(Appended { index, epoch, .. }) => {
                            let done = lock(world).acknowledge(number, &write, index, epoch);
                            ended.push(done);
                            continue;
                        }
                        AppendOutcome::Failed(refused) => {
                            write.maybe |= refused.done == Done::Unknown;
                            failure.get_or_insert(refused);
                        }
                        AppendOutcome::Skipped { .. } => {}
                    }
                    left.push(write);
                }
                writes = left;
            }
            Ok(_) => return ended,
            Err(refused) => {
                for write in &mut writes {
                    write.maybe |= refused.done == Done::Unknown;
                }
                failure = Some(refused);
            }
        }
        let (Some(failure), Some(first)) = (failure, writes.first()) else {
            continue;
        };
        let left = limit.saturating_sub(started.elapsed());
        let next = lock(world).again(first, failure, left);
        match next {
            Ok(wait) => time::sleep(wait).await,
            Err(last) => {
                ended.push(last);
                let mut world = lock(world);
                for write in writes[1..].iter().filter(|write| !write.maybe) {
                    world.denied.insert(write.request, "skipped".to_owned());
                }
                return ended;
            }
        }
    }
    ended
}

#[derive(Clone)]
struct Client {
    world: Shared,

    writer: Writer,

    // The shard that it works on.
    shard: u32,

    epoch: Option<u64>,

    // The index after its last entry, while it knows.
    next: Option<u64>,

    // The shards that it made to follow one, which it may still name long after it
    // lost the claim.
    children: Vec<u32>,

    // The shard refused an entry since its parent didn't name it.
    unopened: bool,
}

impl Client {
    fn new(world: &Shared, number: u128, shard: u32) -> Self {
        Self {
            world: Arc::clone(world),
            writer: Writer::Attempt {
                instance: InstanceId::from_uuid(Uuid::from_u128(number)),
                attempt: AttemptId::from_uuid(Uuid::from_u128(number)),
            },
            shard,
            epoch: None,
            next: None,
            children: Vec::new(),
            unopened: false,
        }
    }

    fn request(&self) -> RequestId {
        lock(&self.world).request()
    }

    fn chance(&self, percent: u64) -> bool {
        lock(&self.world).rng.chance(percent)
    }

    async fn pause(&self, low: u64, high: u64) {
        let pause = lock(&self.world).rng.millis(low, high);
        time::sleep(pause).await;
    }

    fn work_on(&mut self, shard: u32) {
        self.shard = shard;
        self.epoch = None;
        self.next = None;
    }

    // Goes on with one of the shards that follow this one.
    fn follow(&mut self, end: &End) {
        let next = {
            let mut world = lock(&self.world);
            let pick = world.rng.index(end.successors.len());
            end.successors.get(pick).copied()
        };
        self.work_on(next.unwrap_or(self.shard));
    }

    fn ended(&mut self, ended: &Ended) {
        let failure = match ended {
            Ended::Done { index, epoch } => {
                self.epoch = Some(*epoch);
                self.next = Some(index + 1);
                return;
            }
            Ended::Denied(failure) => failure,
            Ended::Unknown => {
                self.next = None;
                return;
            }
        };
        match failure.cause {
            None => self.next = None,
            Some(Cause::ExpectNext | Cause::Snapshot) => self.next = failure.next,
            Some(Cause::Parent) => {
                self.next = failure.next;
                self.unopened = true;
            }
            Some(Cause::Successor) => self.children.clear(),
            Some(Cause::Ended) => match &failure.ended {
                Some(end) => self.follow(end),
                None => lock(&self.world).violation("an end doesn't say what follows".to_owned()),
            },
            Some(_) => {
                self.epoch = None;
                self.next = None;
            }
        }
    }

    async fn claim(&mut self) {
        let Some(tail) = tail(&self.world, self.shard).await else {
            return;
        };
        if let Some(end) = &tail.ended {
            self.follow(end);
            return;
        }

        let call = Call::Claim {
            writer: self.writer,
            request_id: self.request(),
            expect_next: Some(tail.next),
        };
        self.pause(0, 50).await;
        let data = holder_data(self.writer);
        let ended = turn(&self.world, self.shard, call, Some(data)).await;
        self.ended(&ended);
        if self.epoch.is_some() {
            lock(&self.world).shard(self.shard).claimed = true;
        }
    }

    // Appends some entries at once, and answers whether all of them are in.
    async fn append(&mut self) -> bool {
        let count = 1 + lock(&self.world).rng.below(4);
        let next = self.next.filter(|_| self.chance(50));
        let writes = (0..count)
            .map(|position| Write {
                request: self.request(),
                expect_next: next.map(|next| next + position),
                maybe: false,
            })
            .collect();
        let outcomes = append(&self.world, self.shard, self.writer, self.epoch, writes).await;
        for ended in &outcomes {
            let epoch = self.epoch;
            self.ended(ended);
            // An entry that nobody's claim covers doesn't give one.
            if matches!(ended, Ended::Done { .. }) {
                self.epoch = epoch;
            }
        }
        outcomes
            .last()
            .is_some_and(|ended| matches!(ended, Ended::Done { .. }))
    }

    async fn release(&mut self, epoch: u64) {
        let call = Call::Release {
            writer: self.writer,
            request_id: self.request(),
            epoch,
        };
        let _ = turn(&self.world, self.shard, call, None).await;
        self.epoch = None;
    }

    // Makes the shards that are to follow this one, and ends it, at once or some
    // time later, whatever happened to the claim meanwhile.
    async fn split(&mut self, epoch: u64) {
        if self.children.is_empty() {
            self.children = add_children(&self.world, self.shard, epoch);
            if self.children.is_empty() || self.chance(30) {
                return;
            }
        }

        let call = Call::End {
            writer: self.writer,
            request_id: self.request(),
            epoch,
            expect_next: self.next.filter(|_| self.chance(50)),
            successors: self.children.clone(),
        };
        let ended = turn(&self.world, self.shard, call, None).await;
        self.ended(&ended);
        if let Ended::Done { index, .. } = ended {
            lock(&self.world).stats.ends += 1;
            let end = End {
                index,
                successors: mem::take(&mut self.children),
            };
            self.follow(&end);
        }
    }

    async fn snapshot_and_trim(self) {
        let tail = tail(&self.world, self.shard).await;
        let Some(tail) = tail.filter(|tail| tail.next > 1) else {
            return;
        };
        let index = tail.next - 1;
        let put = Call::PutSnapshot {
            writer: self.writer,
            request_id: self.request(),
            epoch: self.epoch,
            index,
            offset: 0,
            last: true,
            objects: false,
        };
        let state = format!("through {index}").into_bytes();
        let put = ask(&self.world, self.shard, put, vec![state]).await;
        if put.is_err() {
            return;
        }

        let trim = Call::Trim {
            writer: self.writer,
            epoch: self.epoch,
            through: index,
        };
        if ask(&self.world, self.shard, trim, Vec::new()).await.is_ok() {
            lock(&self.world).stats.trims += 1;
        }
    }

    async fn run(mut self, until: Instant) {
        while Instant::now() < until {
            self.pause(10, 2_000).await;
            if self.epoch.is_none() {
                if self.chance(10) {
                    let other = lock(&self.world).any_shard();
                    self.work_on(other);
                }

                let claimed = lock(&self.world).shard(self.shard).claimed;
                if claimed || self.chance(20) {
                    if self.chance(30) {
                        self.claim().await;
                    }
                    continue;
                }
            }

            let burst = lock(&self.world).rng.below(8);
            for _ in 0..burst {
                if !self.append().await {
                    break;
                }
            }

            // In the background, as a database does it.
            if self.chance(30) {
                tokio::spawn(self.clone().snapshot_and_trim());
            }

            if let Some(epoch) = self.epoch.filter(|_| self.chance(5)) {
                self.release(epoch).await;
            }

            if let Some(epoch) = self.epoch.filter(|_| self.chance(30)) {
                self.split(epoch).await;
            }

            // The whole program stands still, and goes on with what it knew.
            if self.chance(5) {
                self.pause(5_000, 40_000).await;
            }
        }
    }
}

// Two shards to follow another one, unless there are enough.
fn add_children(world: &Shared, shard: u32, epoch: u64) -> Vec<u32> {
    let children: Vec<u32> = {
        let mut world = lock(world);
        let first = world.shards.len();
        if first + 2 > MAX_SHARDS {
            return Vec::new();
        }

        let numbers: Vec<u32> = (0..).skip(first).take(2).collect();
        for number in &numbers {
            let child = Watched::new(&world.fixture, *number, Some(Parent { shard, epoch }));
            world.shards.push(child);
        }
        numbers
    };
    for child in &children {
        move_shard(world, *child);
    }
    children
}

// Reads all shards with one request at a time, until their ends were seen or
// `until` is over, and says at times how far it is.
async fn read_loop(world: Shared, until: Instant) {
    let mut places: BTreeMap<u32, u64> = BTreeMap::new();
    loop {
        let calm = Instant::now() >= until;
        let reader = {
            let mut held = lock(&world);
            for number in held.numbers() {
                places.entry(number).or_insert(1);
            }
            held.any_worker()
                .map(|(_, ledgers)| (ledgers, held.terms.ledger))
        };
        let request = ReadRequest {
            shards: places
                .iter()
                .map(|(shard, from)| ReadFrom {
                    shard: *shard,
                    from: *from,
                })
                .collect(),
            wait_ms: if calm { 0 } else { 500 },
            limit: Some(100),
        };
        let Some((ledgers, ledger)) = reader else {
            time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok((shards, bodies)) = ledgers.read(ledger, &request).await else {
            time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        if calm && shards.is_empty() {
            return;
        }

        let mut bodies = bodies.into_iter();
        let mut failed = false;
        for read in shards {
            let ReadOutcome::Page(page) = read.outcome else {
                failed = true;
                continue;
            };
            let mut world = lock(&world);
            let id = world.shard(read.shard).route.id;
            if let Some(snapshot) = page.trimmed {
                let place = places[&read.shard];
                if world.read.get(&id).is_none_or(|read| place > *read) {
                    world.violation(format!(
                        "the reader needs shard {} from index {place}, and it was trimmed",
                        read.shard
                    ));
                }

                world.shard(read.shard).first = snapshot.index + 1;
                places.insert(read.shard, snapshot.index + 1);
                continue;
            }

            places.insert(read.shard, page.next);
            for header in page.entries {
                match bodies.next() {
                    Some(data) => world.see(read.shard, header, data),
                    None => world.violation("a read lacks the bytes of an entry".to_owned()),
                }
            }
        }

        if failed {
            time::sleep(Duration::from_millis(100)).await;
        }

        {
            let mut world = lock(&world);
            for (number, next) in &places {
                if world.rng.chance(20) {
                    let id = world.shard(*number).route.id;
                    let read = world.read.entry(id).or_default();
                    *read = (*read).max(next - 1);
                }
            }
        }

        let (asks, rests) = {
            let mut world = lock(&world);
            (world.rng.chance(10), !calm && world.rng.chance(1))
        };
        if asks {
            tails(&world).await;
        }

        // Long enough for a trim to drop what it hasn't read, if one may.
        if rests {
            let rest = lock(&world).rng.millis(60_000, 100_000);
            time::sleep(rest).await;
        }
    }
}

// What the leader says at one time of the ledger's shards.
struct Word {
    version: u64,

    routes: Vec<ShardRoute>,

    rows: Vec<FollowedShard>,
}

fn word(world: &World) -> Arc<Word> {
    Arc::new(Word {
        version: world.version,
        routes: world
            .shards
            .iter()
            .map(|shard| shard.route.clone())
            .collect(),
        rows: world.shards.iter().map(Watched::row).collect(),
    })
}

// Tells every worker of the shards, each after a delay of its own.
fn publish(world: &Shared, changed: &[u32]) {
    let (nodes, word) = {
        let mut world = lock(world);
        for number in changed {
            world.version += 1;
            let version = world.version;
            world.shard(*number).version = version;
        }
        let nodes: Vec<NodeId> = world.workers.keys().copied().collect();
        (nodes, word(&world))
    };
    for node in nodes {
        let word = Arc::clone(&word);
        let delay = lock(world).rng.millis(0, 100);
        let world = Arc::clone(world);
        tokio::spawn(async move {
            time::sleep(delay).await;
            follow(&world, node, &word).await;
        });
    }
}

async fn follow(world: &Shared, node: NodeId, word: &Word) {
    let (ledgers, terms) = {
        let mut world = lock(world);
        let terms = world.terms.clone();
        let Some(worker) = world.workers.get_mut(&node) else {
            return;
        };
        let Some(ledgers) = worker
            .ledgers
            .clone()
            .filter(|_| worker.routed < word.version)
        else {
            return;
        };
        worker.routed = word.version;
        (ledgers, terms)
    };
    let routed = ledgers.route(node, &routes_of(node, &terms, &word.routes));
    let newest = BTreeMap::from([(terms.ledger, word.version)]);
    let page = |_, after| async move {
        let mut shards = word.rows.clone();
        shards.retain(|shard| shard.listed.version > after);
        shards.sort_by_key(|shard| shard.listed.version);
        Ok(ShardPage {
            forgotten: 0,
            next_shard: u32::try_from(word.rows.len())?,
            shards,
            more: false,
        })
    };
    let followed = ledgers.followed().follow(&newest, page).await;
    if let Err(error) = routed.and(followed) {
        lock(world).violation(format!("worker {node} couldn't follow the leader: {error}"));
    }
}

fn take_down(world: &Shared, node: NodeId) {
    let taken = lock(world)
        .workers
        .get_mut(&node)
        .and_then(|worker| worker.ledgers.take());
    let gone = Routes {
        keep_unnamed: true,
        ..Routes::default()
    };
    if let Some(ledgers) = taken
        && let Err(error) = ledgers.route(node, &gone)
    {
        lock(world).violation(format!("worker {node} couldn't stop: {error}"));
    }
}

async fn bring_up(world: &Shared, node: NodeId) {
    let word = {
        let mut held = lock(world);
        let Some(worker) = held.workers.get_mut(&node) else {
            return;
        };
        if worker.ledgers.is_some() {
            return;
        }

        worker.life += 1;
        worker.routed = 0;
        let net = Net {
            world: Arc::clone(world),
            from: node,
            life: worker.life,
        };
        let opened = Ledgers::open(
            worker.root.clone(),
            Arc::new(net.clone()),
            Arc::new(net.clone()),
            Arc::new(net),
        );
        match opened {
            Ok(ledgers) => worker.ledgers = Some(ledgers),
            Err(error) => held.violation(format!("worker {node} didn't start: {error}")),
        }
        word(&held)
    };
    follow(world, node, &word).await;
}

// The leader moves a shard to a live worker, with two others beside it, and asks
// it to find everything the last one reported.
fn move_shard(world: &Shared, number: u32) {
    {
        let mut world = lock(world);
        let Some((sequencer, _)) = world.any_worker() else {
            return;
        };
        let mut others: Vec<NodeId> = world.workers.keys().copied().collect();
        others.retain(|node| *node != sequencer);
        let spare = world.rng.index(others.len());
        others.remove(spare);
        let mut replicas = vec![sequencer];
        replicas.extend(others);

        let shard = world.shard(number);
        let route = &mut shard.route;
        let held: BTreeSet<NodeId> = route.replicas.iter().copied().collect();
        if route.previous.is_empty() && held != replicas.iter().copied().collect() {
            route.previous = route.replicas.clone();
        }
        shard.before = route.sequencer;
        route.generation += 1;
        route.sequencer = Some(sequencer);
        route.replicas = replicas;
        route.settled = false;
        world.stats.moves += 1;
    }
    publish(world, &[number]);
}

// What the leader hears of the sequencers: whether they started, and where their
// shards stand.
fn hear(world: &Shared) {
    let workers: Vec<(NodeId, Ledgers)> = lock(world)
        .workers
        .iter()
        .filter_map(|(node, worker)| Some((*node, worker.ledgers.clone()?)))
        .collect();
    let mut changed = BTreeSet::new();
    for (node, ledgers) in workers {
        let (settled, stopped, report) = (ledgers.settled(), ledgers.stopped(), ledgers.report());
        let mut world = lock(world);
        for stopped in stopped {
            if world
                .sequenced(node, stopped.shard, stopped.generation)
                .is_some()
            {
                world.violation(format!("worker {node} misses entries: {}", stopped.reason));
            }
        }

        if let Some(report) = &report {
            ledgers.reported(report.sequence);
        }

        for used in report.into_iter().flat_map(|report| report.shards) {
            let Some(shard) = world.sequenced(node, used.shard, used.generation) else {
                continue;
            };
            let route = &mut shard.route;
            route.reached = route.reached.max(used.next - 1);
            route.epoch = used.epoch;
            if route.ended != used.ended {
                changed.insert(route.number);
                let successors = used.ended.clone().map_or_default(|end| end.successors);
                route.ended = used.ended;
                for successor in successors {
                    world.shard(successor).route.opened = true;
                    changed.insert(successor);
                }
            }
        }

        for settled in settled {
            if let Some(shard) = world.sequenced(node, settled.shard, settled.generation)
                && !shard.route.settled
            {
                shard.route.settled = true;
                shard.route.previous.clear();
                changed.insert(shard.route.number);
            }
        }
    }

    if !changed.is_empty() {
        publish(world, &changed.into_iter().collect::<Vec<_>>());
    }
}

impl World {
    // The shard, if `node` is its sequencer at this generation.
    fn sequenced(&mut self, node: NodeId, id: ShardId, generation: u64) -> Option<&mut Watched> {
        self.shards.iter_mut().find(|shard| {
            let route = &shard.route;
            (route.id, route.sequencer, route.generation) == (id, Some(node), generation)
        })
    }
}

async fn lead(world: &Shared, until: Instant) {
    while Instant::now() < until {
        let pause = lock(world).rng.millis(50, 500);
        time::sleep(pause).await;
        hear(world);
        let (down, roll, pick, shards) = {
            let mut world = lock(world);
            let down: Vec<NodeId> = world
                .workers
                .iter()
                .filter(|(_, worker)| worker.ledgers.is_none())
                .map(|(node, _)| *node)
                .collect();
            let count = world.workers.len();
            let pick = world.rng.index(count);
            let pick = world.workers.keys().nth(pick).copied();
            let shards: Vec<(u32, bool)> = world
                .shards
                .iter()
                .map(|shard| (shard.route.number, shard.route.settled))
                .collect();
            (down, world.rng.below(100), pick, shards)
        };
        if let Some(node) = pick.filter(|_| roll < 4 && down.is_empty()) {
            take_down(world, node);
        } else if roll < 15 {
            for node in down {
                bring_up(world, node).await;
            }
        }

        for (number, settled) in shards {
            let roll = lock(world).rng.below(100);
            if roll < 2 || (!settled && roll < 10) {
                move_shard(world, number);
            }
        }
    }
}

fn create(seed: u64, memory: &Path) -> Result<Shared> {
    let nodes: Vec<NodeId> = (1..=WORKERS)
        .map(|number| NodeId::from_uuid(Uuid::from_u128(number)))
        .collect();
    let mut workers = BTreeMap::new();
    for node in &nodes {
        workers.insert(
            *node,
            Worker {
                root: StateRoot::new(memory.join(node.to_string())),
                ledgers: None,
                life: 0,
                routed: 0,
            },
        );
    }

    let Fixture {
        mut terms, route, ..
    } = Fixture::create(3)?;
    terms.clients = nodes;
    terms.hold_bytes = Some(terms.max_bytes);
    Ok(Arc::new(Mutex::new(World {
        rng: Rng::new(seed),
        faults: true,
        loss: 2 + seed % 3 * 5,
        workers,
        terms,
        shards: vec![Watched::new(&route, 0, None)],
        fixture: route,
        version: 0,
        requests: 0,
        read: BTreeMap::new(),
        denied: BTreeMap::new(),
        violations: Vec::new(),
        stats: Stats::default(),
    })))
}

async fn run_seed(seed: u64) -> Result<Stats> {
    // Memory, where it exists, since every append is synced.
    let memory = Path::new("/dev/shm");
    let directory = if memory.is_dir() {
        tempfile::tempdir_in(memory)?
    } else {
        tempfile::tempdir()?
    };
    let world = create(seed, directory.path())?;
    let nodes: Vec<NodeId> = lock(&world).workers.keys().copied().collect();
    for node in &nodes {
        bring_up(&world, *node).await;
    }
    move_shard(&world, 0);
    let until = Instant::now() + FAULTS_TIMEOUT;
    let writers: Vec<_> = (1..=WRITERS)
        .map(|number| tokio::spawn(Client::new(&world, number, 0).run(until)))
        .collect();
    let reading = tokio::spawn(read_loop(Arc::clone(&world), until));
    lead(&world, until).await;

    // Faults stop, the shards move once more, and somebody can write.
    for writer in writers {
        writer.abort();
    }
    lock(&world).faults = false;
    for node in &nodes {
        bring_up(&world, *node).await;
    }
    let numbers = lock(&world).numbers();
    for shard in numbers {
        move_shard(&world, shard);
        recover(&world, shard).await;
    }

    reading.abort();
    read_loop(Arc::clone(&world), Instant::now()).await;
    for node in &nodes {
        take_down(&world, *node);
    }
    let mut world = lock(&world);
    world.finish();
    world.stats.epochs = world
        .shards
        .iter()
        .filter_map(|shard| shard.log.values().last())
        .map(|read| read.header.epoch)
        .sum();
    if let Some(violation) = world.violations.first() {
        return Err(format!("seed {seed}: {violation}").into());
    }
    Ok(mem::take(&mut world.stats))
}

// Without faults, a shard takes entries again, or says why it takes none.
async fn recover(world: &Shared, shard: u32) {
    let deadline = Instant::now() + RECOVERY_TIMEOUT;
    let mut client = Client::new(world, WRITERS + 1, shard);
    let mut completed = 0;
    while Instant::now() < deadline {
        time::sleep(Duration::from_millis(100)).await;
        hear(world);
        if completed < 3 && client.shard == shard && !client.unopened {
            if client.epoch.is_none() {
                client.claim().await;
            } else if client.append().await {
                completed += 1;
            }
            continue;
        }

        let answered = ask(world, shard, Call::Snapshots, Vec::new()).await;
        if let Ok((Answer::Snapshots { snapshots }, _)) = answered {
            let mut world = lock(world);
            let watched = world.shard(shard);
            watched.unopened = client.unopened;
            watched.saved = !snapshots.is_empty();
            return;
        }
    }
    lock(world).violation(format!("shard {shard} doesn't answer at the end"));
}

fn play(seed: u64, mutation: Mutation) -> Result<Stats> {
    mutation::set(mutation);
    let result = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?
        .block_on(run_seed(seed));
    mutation::set(Mutation::None);
    result
}

#[test]
fn test_shards_keep_their_promises_to_writers_that_retry_race_and_split() -> Result {
    let mut totals = Stats::default();
    for seed in 1..=SEEDS {
        let stats = play(seed, Mutation::None)?;
        totals.acknowledged += stats.acknowledged;
        totals.denied += stats.denied;
        totals.unknown += stats.unknown;
        totals.retried += stats.retried;
        totals.moves += stats.moves;
        totals.trims += stats.trims;
        totals.epochs += stats.epochs;
        totals.ends += stats.ends;
    }

    // The schedules reach the cases the test is for.
    assert!(totals.acknowledged > 2000, "{totals:?}");
    assert!(totals.denied > 100, "{totals:?}");
    assert!(totals.retried > 500, "{totals:?}");
    assert!(totals.moves > 200, "{totals:?}");
    assert!(totals.trims > 50, "{totals:?}");
    assert!(totals.epochs > 100, "{totals:?}");
    assert!(totals.ends > 20, "{totals:?}");
    Ok(())
}

#[test]
fn test_every_weakened_rule_breaks_a_promise_in_some_schedule() {
    for mutation in [
        Mutation::SkipWindow,
        Mutation::SkipPlace,
        Mutation::SkipClaim,
        Mutation::FailAsNotDone,
        Mutation::TrimWindow,
        Mutation::TrimUnread,
        Mutation::ForgetEnd,
        Mutation::OpenEarly,
        Mutation::NameAny,
        Mutation::EndUnsaved,
    ] {
        assert!(
            (1..=10 * SEEDS).any(|seed| play(seed, mutation).is_err()),
            "no schedule needs the rule that {mutation:?} weakens"
        );
    }
}
