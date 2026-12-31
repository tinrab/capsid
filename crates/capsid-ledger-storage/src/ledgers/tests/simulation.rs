// A simulation of one shard on four workers, above the one of its log: writers
// that retry, race for claims, are paused and go on with what they knew, and
// snapshot and trim, while a leader moves the sequencer and the replicas, and
// workers go down and come back from their files. The network delays every
// message and loses some, and the clock is paused, so a seed always plays the
// same schedule.
//
// It checks what the shard promises a writer: that an acknowledged entry stays
// at its index, that no write lands twice however often it is retried, that no
// write goes in under an epoch that isn't the shard's, that one which was said
// not to be done never turns up, and that `tail` covers everything that was
// acknowledged before. Each rule that `crate::mutation` weakens must make it
// fail.

use std::{mem, path::Path};

use capsid_core::{random::Rng, uuid::Uuid};
use capsid_model::ledger::{Cause, DEDUPE_WINDOW_MS, Done, Tail, WriteFailure};
use tokio::runtime;

use super::*;
use crate::mutation::{self, Mutation};

const WORKERS: u128 = 4;

const WRITERS: u128 = 4;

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

    // The newest route it took.
    routed: (u64, bool),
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
}

struct Read {
    header: EntryHeader,

    data: Vec<u8>,
}

struct World {
    rng: Rng,

    faults: bool,

    // The percent of messages lost while there are faults.
    loss: u64,

    workers: BTreeMap<NodeId, Worker>,

    terms: LedgerTerms,

    route: ShardRoute,

    // The sequencer before the last move, which some calls still go to.
    before: Option<NodeId>,

    requests: u128,

    // What readers saw, by index.
    log: BTreeMap<u64, Read>,

    // The writes that were answered, by index, with their epoch.
    acknowledged: BTreeMap<u64, (RequestId, u64)>,

    // The writes that were said not to be done.
    denied: BTreeMap<RequestId, String>,

    violations: Vec<String>,

    stats: Stats,
}

type Shared = Arc<Mutex<World>>;

impl World {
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

    // How long a writer waits before it tries again, or how its write ended.
    // `maybe` says that one of its tries may have done it.
    fn again(
        &mut self,
        request: RequestId,
        failure: Box<WriteFailure>,
        maybe: bool,
        left: Duration,
    ) -> Result<Duration, Ended> {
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
    fn see(&mut self, header: EntryHeader, data: Vec<u8>) {
        let index = header.index;
        if let Some(read) = self.log.get(&index) {
            if read.header != header || read.data != data {
                self.violation(format!("index {index} was read with two contents"));
            }
            return;
        }

        let named = String::from_utf8_lossy(&data).into_owned();
        if header.kind == EntryKind::Data && named != header.epoch.to_string() {
            self.violation(format!(
                "a write of epoch {named} is at index {index}, in epoch {}",
                header.epoch
            ));
        }
        self.log.insert(index, Read { header, data });
    }

    // What only shows once everything was read, from `first` on at the end.
    fn finish(&mut self, first: u64) {
        let mut violations = Vec::new();
        for (index, (request, epoch)) in self.acknowledged.range(first..) {
            let held = self.log.get(index);
            if held.is_none_or(|read| {
                (read.header.request_id, read.header.epoch) != (*request, *epoch)
            }) {
                violations.push(format!("acknowledged entry {index} is gone"));
            }
        }

        let mut places: BTreeMap<RequestId, u64> = BTreeMap::new();
        let mut last: Option<&EntryHeader> = None;
        for (index, Read { header, .. }) in &self.log {
            if let Some((request, _)) = self.acknowledged.get(index)
                && *request != header.request_id
            {
                violations.push(format!("index {index} was acknowledged to another write"));
            }

            if let Some(other) = places.insert(header.request_id, *index) {
                violations.push(format!("one write is at indexes {other} and {index}"));
            }

            if let Some(reason) = self.denied.get(&header.request_id) {
                violations.push(format!(
                    "a write that was said not to be done is at index {index}: {reason}"
                ));
            }

            if let Some(last) = last.filter(|last| last.index + 1 == *index) {
                let step = u64::from(header.kind != EntryKind::Data);
                if header.epoch != last.epoch + step {
                    violations.push(format!(
                        "index {index} has epoch {} after {}",
                        header.epoch, last.epoch
                    ));
                }

                if header.committed_at < last.committed_at {
                    violations.push(format!("the time goes back at index {index}"));
                }
            }
            last = Some(header);
        }
        self.violations.extend(violations);
    }
}

struct Net {
    world: Shared,

    from: NodeId,

    life: u64,
}

impl Peers<Request, Reply> for Net {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move {
            let delay = lock(&self.world).rng.millis(0, 10);
            time::sleep(delay).await;
            let (target, life) = {
                let mut world = lock(&self.world);
                if world.lost() || !world.alive(self.from, self.life) {
                    return Err(Error::busy("the request was lost"));
                }

                let worker = world.workers.get(&node);
                worker
                    .and_then(|worker| Some((worker.ledgers.clone()?, worker.life)))
                    .ok_or_else(|| Error::busy("the worker is down"))?
            };
            let reply = target.serve(self.from, request).await?;
            let delay = lock(&self.world).rng.millis(0, 10);
            time::sleep(delay).await;
            let mut world = lock(&self.world);
            if world.lost() || !world.alive(self.from, self.life) || !world.alive(node, life) {
                return Err(Error::busy("the reply was lost"));
            }
            Ok(reply)
        })
    }
}

fn failed(category: Category, reason: &str) -> Box<WriteFailure> {
    Box::new(WriteFailure::new(category, reason.to_owned()))
}

// A call from a sandbox to the sequencer that it knows, at times the one before
// the last move.
async fn ask(
    world: &Shared,
    call: Call,
    bodies: Vec<Vec<u8>>,
) -> Result<(Answer, Vec<Vec<u8>>), Box<WriteFailure>> {
    let delay = lock(world).rng.millis(0, 20);
    time::sleep(delay).await;
    let busy = |reason| failed(Category::Busy, reason);
    let (ledgers, node, life, shard) = {
        let mut world = lock(world);
        if world.lost() {
            return Err(busy("the call was lost"));
        }

        let node = if world.rng.chance(10) {
            world.before
        } else {
            world.route.sequencer
        };
        let shard = world.route.id;
        node.and_then(|node| {
            let worker = world.workers.get(&node)?;
            Some((worker.ledgers.clone()?, node, worker.life, shard))
        })
        .ok_or_else(|| busy("the worker is down"))?
    };
    let unknown = |reason| failed(Category::TimedOut, reason);
    let answer = time::timeout(ANSWER_TIMEOUT, ledgers.call(node, shard, call, bodies))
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

async fn tail(world: &Shared) -> Option<Tail> {
    let (index, epoch) = {
        let world = lock(world);
        let newest = world.acknowledged.last_key_value();
        newest.map_or((0, 0), |(index, (_, epoch))| (*index, *epoch))
    };
    let Ok((Answer::Tail(tail), _)) = ask(world, Call::Tail, Vec::new()).await else {
        return None;
    };
    if tail.next <= index || tail.epoch < epoch {
        lock(world).violation(format!(
            "a tail at {} and epoch {} came after index {index} and epoch {epoch}",
            tail.next, tail.epoch
        ));
    }

    let holder = tail.holder.as_ref();
    if holder.is_some_and(|holder| holder.data != Some(holder_data(holder.writer))) {
        lock(world).violation(format!("a tail names {holder:?} with another's data"));
    }
    Some(tail)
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

// Sends a write until it is answered, or its writer has enough.
async fn write(world: &Shared, call: Call, body: Option<String>) -> Ended {
    let (request_id, expected) = match &call {
        Call::Append {
            request_id,
            expect_next,
            ..
        }
        | Call::Claim {
            request_id,
            expect_next,
            ..
        } => (*request_id, *expect_next),
        Call::Release { request_id, .. } => (*request_id, None),
        _ => return Ended::Unknown,
    };
    let bodies: Vec<Vec<u8>> = body.into_iter().map(String::into_bytes).collect();
    let started = Instant::now();
    let mut maybe = false;
    loop {
        let failure = match ask(world, call.clone(), bodies.clone()).await {
            Ok((
                Answer::Appended(Appended { index, epoch, .. })
                | Answer::Claimed(Claimed { index, epoch, .. }),
                _,
            )) => {
                let mut world = lock(world);
                world.stats.acknowledged += 1;
                if expected.is_some_and(|expected| expected != index) {
                    world.violation(format!("a write that expected {expected:?} is at {index}"));
                }

                let written = (request_id, epoch);
                if world
                    .acknowledged
                    .insert(index, written)
                    .is_some_and(|other| other != written)
                {
                    world.violation(format!("index {index} was acknowledged to two writes"));
                }
                return Ended::Done { index, epoch };
            }
            Ok(_) => return Ended::Unknown,
            Err(failure) => failure,
        };
        maybe |= failure.done == Done::Unknown;
        let limit = expected.map_or(RETRY_TIMEOUT, |_| Duration::MAX);
        let left = limit.saturating_sub(started.elapsed());
        let next = lock(world).again(request_id, failure, maybe, left);
        match next {
            Ok(wait) => time::sleep(wait).await,
            Err(ended) => return ended,
        }
    }
}

#[derive(Clone)]
struct Client {
    world: Shared,

    writer: Writer,

    epoch: Option<u64>,

    // The index after its last entry, while it knows.
    next: Option<u64>,
}

impl Client {
    fn new(world: &Shared, number: u128) -> Self {
        Self {
            world: Arc::clone(world),
            writer: Writer::Attempt {
                instance: InstanceId::from_uuid(Uuid::from_u128(number)),
                attempt: AttemptId::from_uuid(Uuid::from_u128(number)),
            },
            epoch: None,
            next: None,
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

    fn ended(&mut self, ended: &Ended) {
        match ended {
            Ended::Done { index, epoch } => {
                self.epoch = Some(*epoch);
                self.next = Some(index + 1);
            }
            Ended::Denied(failure) if failure.cause == Some(Cause::ExpectNext) => {
                self.next = failure.next;
            }
            Ended::Denied(failure) if failure.cause.is_some() => {
                self.epoch = None;
                self.next = None;
            }
            Ended::Denied(_) | Ended::Unknown => self.next = None,
        }
    }

    async fn claim(&mut self) {
        let Some(tail) = tail(&self.world).await else {
            return;
        };
        let call = Call::Claim {
            writer: self.writer,
            request_id: self.request(),
            expect_next: Some(tail.next),
        };
        self.pause(0, 50).await;
        let data = holder_data(self.writer);
        let ended = write(&self.world, call, Some(data)).await;
        self.ended(&ended);
    }

    async fn append(&mut self) -> bool {
        let epoch = self.epoch;
        let call = Call::Append {
            writer: self.writer,
            request_id: self.request(),
            epoch,
            expect_next: self.next.filter(|_| self.chance(50)),
        };
        let body = epoch.unwrap_or_default().to_string();
        let ended = write(&self.world, call, Some(body)).await;
        self.ended(&ended);
        matches!(ended, Ended::Done { .. })
    }

    async fn release(&mut self, epoch: u64) {
        let call = Call::Release {
            writer: self.writer,
            request_id: self.request(),
            epoch,
        };
        let _ = write(&self.world, call, None).await;
        self.epoch = None;
    }

    async fn snapshot_and_trim(self) {
        let Some(tail) = tail(&self.world).await.filter(|tail| tail.next > 1) else {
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
        if ask(&self.world, put, vec![state]).await.is_err() {
            return;
        }

        let trim = Call::Trim {
            writer: self.writer,
            epoch: self.epoch,
            through: index,
        };
        if ask(&self.world, trim, Vec::new()).await.is_ok() {
            lock(&self.world).stats.trims += 1;
        }
    }

    async fn run(mut self, until: Instant) {
        while Instant::now() < until {
            self.pause(10, 2_000).await;
            if self.epoch.is_none() && (self.chance(20) || lock(&self.world).stats.epochs > 0) {
                if self.chance(20) {
                    self.claim().await;
                    lock(&self.world).stats.epochs += u64::from(self.epoch.is_some());
                }
                continue;
            }

            let burst = lock(&self.world).rng.below(12);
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

            // The whole program stands still, and goes on with what it knew.
            if self.chance(5) {
                self.pause(5_000, 40_000).await;
            }
        }
    }
}

// Reads until the shard's end was seen, or once `until` is over.
async fn read_loop(world: Shared, until: Instant) -> u64 {
    let mut from = 1;
    let mut first = 1;
    loop {
        let calm = Instant::now() >= until;
        let call = Call::Read {
            from,
            limit: 100,
            wait_ms: if calm { 0 } else { 500 },
        };
        let Ok((Answer::Page(page), bodies)) = ask(&world, call, Vec::new()).await else {
            time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        if let Some(snapshot) = page.trimmed {
            from = snapshot.index + 1;
            first = from;
            continue;
        }

        let ended = page.entries.is_empty();
        from = page.next;
        let mut world = lock(&world);
        for (header, data) in page.entries.into_iter().zip(bodies) {
            world.see(header, data);
        }

        if calm && ended {
            return first;
        }
    }
}

// Gives every worker the route, each after a delay of its own.
fn publish(world: &Shared) {
    let nodes: Vec<NodeId> = lock(world).workers.keys().copied().collect();
    for node in nodes {
        let route = lock(world).route.clone();
        let delay = lock(world).rng.millis(0, 100);
        let world = Arc::clone(world);
        tokio::spawn(async move {
            time::sleep(delay).await;
            follow(&world, node, &route);
        });
    }
}

fn follow(world: &Shared, node: NodeId, route: &ShardRoute) {
    let (ledgers, routes) = {
        let mut world = lock(world);
        let Some(worker) = world.workers.get_mut(&node) else {
            return;
        };
        let newer = (route.generation, route.settled);
        if worker.routed >= newer {
            return;
        }

        let Some(ledgers) = worker.ledgers.clone() else {
            return;
        };
        worker.routed = newer;
        (ledgers, routes_of(node, &world.terms, route))
    };
    if let Err(error) = ledgers.route(node, &routes) {
        lock(world).violation(format!("worker {node} couldn't follow its route: {error}"));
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

fn bring_up(world: &Shared, node: NodeId) {
    let route = {
        let mut held = lock(world);
        let Some(worker) = held.workers.get_mut(&node) else {
            return;
        };
        if worker.ledgers.is_some() {
            return;
        }

        worker.life += 1;
        worker.routed = (0, false);
        let net = Net {
            world: Arc::clone(world),
            from: node,
            life: worker.life,
        };
        match Ledgers::open(worker.root.clone(), Arc::new(net), Arc::new(Keys)) {
            Ok(ledgers) => worker.ledgers = Some(ledgers),
            Err(error) => held.violation(format!("worker {node} didn't start: {error}")),
        }
        held.route.clone()
    };
    follow(world, node, &route);
}

// The leader moves the shard to a live worker, with two others beside it, and
// asks it to find everything the last one reported.
fn move_shard(world: &Shared) {
    {
        let mut world = lock(world);
        let up: Vec<NodeId> = world
            .workers
            .iter()
            .filter(|(_, worker)| worker.ledgers.is_some())
            .map(|(node, _)| *node)
            .collect();
        let pick = world.rng.index(up.len());
        let Some(sequencer) = up.get(pick).copied() else {
            return;
        };
        let mut others: Vec<NodeId> = world.workers.keys().copied().collect();
        others.retain(|node| *node != sequencer);
        let spare = world.rng.index(others.len());
        others.remove(spare);
        let mut replicas = vec![sequencer];
        replicas.extend(others);

        let held: BTreeSet<NodeId> = world.route.replicas.iter().copied().collect();
        if world.route.previous.is_empty() && held != replicas.iter().copied().collect() {
            world.route.previous = world.route.replicas.clone();
        }
        world.before = world.route.sequencer;
        world.route.generation += 1;
        world.route.sequencer = Some(sequencer);
        world.route.replicas = replicas;
        world.route.settled = false;
        world.stats.moves += 1;
    }
    publish(world);
}

// What the leader hears of the sequencer: whether it started, and how far its
// log goes.
fn hear(world: &Shared) {
    let sequencer = {
        let world = lock(world);
        world.route.sequencer.and_then(|node| {
            let worker = world.workers.get(&node)?;
            Some((worker.ledgers.clone()?, node))
        })
    };
    let Some((ledgers, node)) = sequencer else {
        return;
    };
    let settled = ledgers.settled().into_iter().next();
    let stopped = ledgers.stopped().into_iter().next();
    let report = ledgers.report();
    let mut held = lock(world);
    let generation = held.route.generation;
    if let Some(stopped) = stopped.filter(|stopped| stopped.generation == generation) {
        held.violation(format!("worker {node} misses entries: {}", stopped.reason));
    }

    if let Some(report) = report {
        ledgers.reported(report.sequence);
        for used in report.shards {
            held.route.reached = held.route.reached.max(used.next - 1);
        }
    }

    let settles =
        !held.route.settled && settled.is_some_and(|settled| settled.generation == generation);
    if settles {
        held.route.settled = true;
        held.route.previous.clear();
        drop(held);
        publish(world);
    }
}

async fn lead(world: &Shared, until: Instant) {
    while Instant::now() < until {
        let pause = lock(world).rng.millis(50, 500);
        time::sleep(pause).await;
        hear(world);
        let (down, roll, pick, settled) = {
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
            (down, world.rng.below(100), pick, world.route.settled)
        };
        if let Some(node) = pick.filter(|_| roll < 4 && down.is_empty()) {
            take_down(world, node);
        } else if roll < 15 {
            for node in down {
                bring_up(world, node);
            }
        }

        let roll = lock(world).rng.below(100);
        if roll < 3 || (!settled && roll < 10) {
            move_shard(world);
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
                routed: (0, false),
            },
        );
    }

    let fixture = Fixture::create(3)?;
    Ok(Arc::new(Mutex::new(World {
        rng: Rng::new(seed),
        faults: true,
        loss: 2 + seed % 3 * 5,
        workers,
        terms: fixture.terms.clone(),
        route: ShardRoute {
            id: ShardId::from_uuid(Uuid::from_u128(1)),
            generation: 0,
            sequencer: None,
            replicas: Vec::new(),
            ..fixture.route.clone()
        },
        before: None,
        requests: 0,
        log: BTreeMap::new(),
        acknowledged: BTreeMap::new(),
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
        bring_up(&world, *node);
    }
    move_shard(&world);
    let until = Instant::now() + FAULTS_TIMEOUT;
    let writers: Vec<_> = (1..=WRITERS)
        .map(|number| tokio::spawn(Client::new(&world, number).run(until)))
        .collect();
    let reading = tokio::spawn(read_loop(Arc::clone(&world), until));
    lead(&world, until).await;

    // Faults stop, the shard moves once more, and somebody can write.
    for writer in writers {
        writer.abort();
    }
    lock(&world).faults = false;
    for node in &nodes {
        bring_up(&world, *node);
    }
    move_shard(&world);
    let calm = Instant::now() + RECOVERY_TIMEOUT;
    let mut client = Client::new(&world, WRITERS + 1);
    let mut completed = 0;
    while Instant::now() < calm && completed < 5 {
        time::sleep(Duration::from_millis(100)).await;
        hear(&world);
        if client.epoch.is_none() {
            client.claim().await;
        } else if client.append().await {
            completed += 1;
        }
    }
    if completed < 5 {
        lock(&world).violation("nobody could write once faults stopped".to_owned());
    }

    reading.abort();
    let first = read_loop(Arc::clone(&world), Instant::now()).await;
    for node in &nodes {
        take_down(&world, *node);
    }
    let mut world = lock(&world);
    world.finish(first);
    let newest = world.log.last_key_value();
    let epochs = newest.map_or(0, |(_, read)| read.header.epoch);
    world.stats.epochs = epochs;
    if let Some(violation) = world.violations.first() {
        return Err(format!("seed {seed}: {violation}").into());
    }
    Ok(mem::take(&mut world.stats))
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
fn test_a_shard_keeps_its_promises_to_writers_that_retry_and_race() -> Result {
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
    }

    // The schedules reach the cases the test is for.
    assert!(totals.acknowledged > 2000, "{totals:?}");
    assert!(totals.denied > 100, "{totals:?}");
    assert!(totals.retried > 500, "{totals:?}");
    assert!(totals.moves > 200, "{totals:?}");
    assert!(totals.trims > 50, "{totals:?}");
    assert!(totals.epochs > 100, "{totals:?}");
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
    ] {
        assert!(
            (1..=10 * SEEDS).any(|seed| play(seed, mutation).is_err()),
            "no schedule needs the rule that {mutation:?} weakens"
        );
    }
}
