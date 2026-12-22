// A simulation of one log on four workers, after the durable one: a
// network whose every message the seeded schedule delays or loses, a leader
// that changes the sequencer and the replicas while appends, claims,
// snapshots, and trims are on their way, and workers that go down and come
// back from their files. It runs on a paused clock, so a seed always plays
// the same schedule.
//
// It checks that no acknowledged entry is lost or replaced, that every
// replica's committed prefix is the same, that no replica trims past its
// snapshot, and that appends complete once faults stop. Each weakened rule
// of `crate::mutation` must make it fail, except `LastEntry`, which few seeds
// reach and `adopted_second` plays by hand.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    path::{Path, PathBuf},
    slice,
    sync::{Arc, Mutex},
    time::Duration,
};

use capsid_core::{len_u64, sync::lock, testing::Result, uuid::Uuid};
use capsid_protocol::ContentDigest;
use capsid_quorum::Sending;
use tokio::{
    runtime,
    task::{self, AbortHandle},
    time::{self, Instant},
};

use super::*;
use crate::{
    mutation::{self, Mutation},
    store::{SegmentStore, SnapshotMeta},
    testing::fixed_cipher,
};

const LOG: &str = "test/log";

const WORKERS: u128 = 4;

const SEEDS: u64 = 40;

// How many seeds a weakened rule may pass before the test fails.
const MUTATION_SEEDS: u64 = 400;

// How long each seed runs with faults, then without.
const FAULTS_TIMEOUT: Duration = Duration::from_secs(20);

const RECOVERY_TIMEOUT: Duration = Duration::from_secs(10);

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut value = self.0;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        self.0 = value;
        value
    }

    fn below(&mut self, count: u64) -> u64 {
        self.next() % count.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn millis(&mut self, low: u64, high: u64) -> Duration {
        Duration::from_millis(low + self.below(high - low + 1))
    }
}

fn node_id(index: u128) -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(index + 1))
}

struct Worker {
    directory: PathBuf,

    store: Arc<Mutex<SegmentStore>>,

    routed: Option<Routed>,

    up: bool,

    // The sequencer this worker runs, once it served.
    sequencer: Option<Sequencer>,

    tasks: Vec<AbortHandle>,
}

#[derive(Debug, Clone, Default)]
struct Leader {
    generation: u64,

    sequencer: Option<NodeId>,

    replicas: Vec<NodeId>,

    previous: Vec<NodeId>,
}

#[derive(Debug, Default)]
struct Stats {
    acknowledged: usize,

    failed: usize,

    generations: u64,

    served: usize,

    snapshots: usize,

    restarts: usize,
}

struct World {
    workers: BTreeMap<NodeId, Worker>,

    rng: Rng,

    faults: bool,

    // The percent of messages lost while there are faults.
    loss: u64,

    leader: Leader,

    acknowledged: BTreeMap<u64, Vec<u8>>,

    violations: Vec<String>,

    stats: Stats,

    written: u64,
}

type Shared = Arc<Mutex<World>>;

#[derive(Clone)]
struct Net {
    world: Shared,

    from: NodeId,
}

impl Peers<Request, Reply> for Net {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        Box::pin(async move {
            let delay = lock(&self.world).rng.millis(0, 10);
            time::sleep(delay).await;
            let reply = {
                let mut world = lock(&self.world);
                let loss = world.loss;
                if world.faults && world.rng.chance(loss) {
                    return Err(Error::busy("the request was lost"));
                }
                let worker = world
                    .workers
                    .get(&node)
                    .ok_or_else(|| Error::busy("no such worker"))?;
                if !worker.up {
                    return Err(Error::busy("the worker is down"));
                }
                let routed = worker
                    .routed
                    .ok_or_else(|| Error::busy("the worker has no route"))?;
                let store = Arc::clone(&worker.store);
                let mut store = lock(&store);
                replica::serve(&mut store, routed, self.from, &request)?
            };
            let delay = lock(&self.world).rng.millis(0, 10);
            time::sleep(delay).await;
            let mut world = lock(&self.world);
            let loss = world.loss;
            if world.faults && world.rng.chance(loss) {
                return Err(Error::busy("the reply was lost"));
            }
            Ok(reply)
        })
    }
}

fn violation(world: &Shared, message: String) {
    lock(world).violations.push(message);
}

// Every acknowledged entry this store holds must be the one acknowledged,
// and a store that trimmed must hold a snapshot at or past its trim point.
fn check_store(world: &Shared, node: NodeId, store: &SegmentStore, upto: u64, when: &str) {
    let acknowledged = lock(world).acknowledged.clone();
    let first = store.first();
    if first > 1
        && store
            .snapshot()
            .is_none_or(|snapshot| snapshot.index + 1 < first)
    {
        violation(
            world,
            format!("{when}: worker {node} trimmed to {first} past its snapshot"),
        );
    }
    let entries = match store.read(first, upto, usize::MAX, u64::MAX) {
        Ok(entries) => entries,
        Err(error) => {
            violation(world, format!("{when}: worker {node} can't read: {error}"));
            return;
        }
    };
    let held: BTreeMap<u64, Vec<u8>> = entries
        .into_iter()
        .map(|entry| (entry.index, entry.data))
        .collect();
    if first > upto {
        return;
    }
    for (index, data) in acknowledged.range(first..=upto) {
        if held.get(index) != Some(data) {
            violation(
                world,
                format!(
                    "{when}: worker {node} lost acknowledged entry {index}: holds {:?}",
                    held.get(index)
                        .map(|data| String::from_utf8_lossy(data).into_owned())
                ),
            );
        }
    }
}

fn spawn(world: &Shared, node: NodeId, future: impl Future<Output = ()> + 'static) {
    let task = task::spawn_local(future);
    if let Some(worker) = lock(world).workers.get_mut(&node) {
        worker.tasks.push(task.abort_handle());
    }
}

// A worker's sequencer for the leader's generation: it waits for its routes
// and claims, again while the generation is current, as the ledger worker
// does; it serves once the leader dropped `previous`.
fn start_sequencer(world: &Shared, route: SegmentRoute) {
    let node = route.sequencer;
    let shared = Arc::clone(world);
    spawn(world, node, async move {
        loop {
            let ready = {
                let world = lock(&shared);
                let Some(worker) = world.workers.get(&node) else {
                    return;
                };
                if world.leader.generation != route.generation || !worker.up {
                    return;
                }
                worker
                    .routed
                    .is_some_and(|routed| routed.generation == route.generation)
            };
            if !ready {
                time::sleep(Duration::from_millis(5)).await;
                continue;
            }

            let store = match lock(&shared).workers.get(&node) {
                Some(worker) => Arc::clone(&worker.store),
                None => return,
            };
            let net = Net {
                world: Arc::clone(&shared),
                from: node,
            };
            match Sequencer::start(route.clone(), node, Arc::clone(&store), Arc::new(net)).await {
                Ok(sequencer) => {
                    let end = sequencer.end();
                    {
                        let held = lock(&store);
                        check_store(
                            &shared,
                            node,
                            &held,
                            end,
                            &format!("generation {} served", route.generation),
                        );
                    }
                    let newest = lock(&shared)
                        .acknowledged
                        .last_key_value()
                        .map(|(index, _)| *index);
                    if let Some(index) = newest
                        && index > end
                    {
                        violation(
                            &shared,
                            format!(
                                "generation {} served from {} after {index} was acknowledged",
                                route.generation, end
                            ),
                        );
                    }
                    let mut world = lock(&shared);
                    world.stats.served += 1;
                    if world.leader.generation == route.generation {
                        world.leader.previous.clear();
                    }
                    if let Some(worker) = world.workers.get_mut(&node) {
                        worker.sequencer = Some(sequencer);
                    }
                    return;
                }
                Err(_) => {
                    time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
    });
}

fn current(world: &Shared) -> Option<Sequencer> {
    let world = lock(world);
    let node = world.leader.sequencer?;
    let worker = world.workers.get(&node)?;
    let sequencer = worker.sequencer.clone()?;
    (worker.up && sequencer.route().generation == world.leader.generation).then_some(sequencer)
}

async fn append_one(world: &Shared, sequencer: &Sequencer) -> bool {
    let data = {
        let mut world = lock(world);
        world.written += 1;
        format!("entry {}", world.written).into_bytes()
    };
    let appended = sequencer.append(|first| Ok((first, vec![data.clone()])));
    let Ok(Placed { first, last, .. }) = appended else {
        return false;
    };
    if sequencer
        .wait(last, Instant::now() + Duration::from_secs(2))
        .await
        .is_ok()
    {
        let mut world = lock(world);
        world.stats.acknowledged += 1;
        if let Some(before) = world.acknowledged.insert(first, data.clone())
            && before != data
        {
            world
                .violations
                .push(format!("index {first} was acknowledged twice"));
        }
        true
    } else {
        lock(world).stats.failed += 1;
        false
    }
}

async fn snapshot_and_trim(world: &Shared, sequencer: &Sequencer) {
    let index = sequencer.committed();
    if index == 0 {
        return;
    }
    let data = format!("state through {index}").into_bytes();
    let generation = {
        let store = lock(sequencer.store());
        let Some(generation) = store.generation_at(index) else {
            return;
        };
        if store.write_snapshot_part(0, &data).is_err() {
            return;
        }
        generation
    };
    let meta = SnapshotMeta {
        index,
        generation,
        size_bytes: len_u64(data.len()),
        digest: ContentDigest::of(&data),
        meta: serde_json::Value::Null,
    };
    if sequencer.commit_snapshot(&meta).await.is_ok() {
        lock(world).stats.snapshots += 1;
        let _ = sequencer.trim(index).await;
    }
}

fn reroute(world: &Shared) {
    let (leader, nodes) = {
        let world = lock(world);
        (
            world.leader.clone(),
            world.workers.keys().copied().collect::<Vec<_>>(),
        )
    };
    let routed = leader.sequencer.map(|sequencer| Routed {
        generation: leader.generation,
        sequencer,
    });
    for node in nodes {
        let shared = Arc::clone(world);
        let delay = lock(world).rng.millis(0, 30);
        task::spawn_local(async move {
            time::sleep(delay).await;
            let mut world = lock(&shared);
            if let Some(worker) = world.workers.get_mut(&node)
                && worker.up
                && routed.is_some_and(|routed| {
                    worker
                        .routed
                        .is_none_or(|held| held.generation < routed.generation)
                })
            {
                worker.routed = routed;
            }
        });
    }
}

// The leader moves the log: a new sequencer among the live workers and
// three replicas, the sequencer's first, with the replicas before as
// `previous` until the new sequencer serves.
fn move_log(world: &Shared) {
    let route = {
        let mut world = lock(world);
        let up: Vec<NodeId> = world
            .workers
            .iter()
            .filter(|(_, worker)| worker.up)
            .map(|(node, _)| *node)
            .collect();
        if up.is_empty() {
            return;
        }
        let sequencer = up[usize::try_from(world.rng.below(len_u64(up.len()))).unwrap_or_default()];
        let mut replicas = vec![sequencer];
        let mut others: Vec<NodeId> = world
            .workers
            .keys()
            .copied()
            .filter(|node| *node != sequencer)
            .collect();
        while replicas.len() < 3 && !others.is_empty() {
            let pick = usize::try_from(world.rng.below(len_u64(others.len()))).unwrap_or_default();
            replicas.push(others.remove(pick));
        }
        let old = world.leader.clone();
        let previous = if !old.previous.is_empty() {
            old.previous.clone()
        } else if old.replicas.iter().collect::<BTreeSet<_>>()
            != replicas.iter().collect::<BTreeSet<_>>()
        {
            old.replicas.clone()
        } else {
            Vec::new()
        };
        world.leader = Leader {
            generation: old.generation + 1,
            sequencer: Some(sequencer),
            replicas: replicas.clone(),
            previous: previous.clone(),
        };
        world.stats.generations += 1;
        for worker in world.workers.values_mut() {
            if let Some(sequencer) = worker.sequencer.take() {
                sequencer.stop();
            }
        }
        SegmentRoute {
            log: LOG.to_owned(),
            generation: old.generation + 1,
            sequencer,
            replicas,
            previous,
            // Each other generation keeps two snapshots, so a new sequencer
            // meets a replica that kept another count.
            keep_snapshots: if old.generation.is_multiple_of(2) {
                1
            } else {
                2
            },
        }
    };
    reroute(world);
    start_sequencer(world, route);
}

fn take_down(world: &Shared, node: NodeId) {
    let mut world = lock(world);
    if let Some(worker) = world.workers.get_mut(&node) {
        worker.up = false;
        if let Some(sequencer) = worker.sequencer.take() {
            sequencer.stop();
        }
        for task in worker.tasks.drain(..) {
            task.abort();
        }
    }
}

// A worker comes back from its files, with the leader's routes.
fn bring_up(world: &Shared, node: NodeId) -> Result {
    let mut world = lock(world);
    let leader = world.leader.clone();
    world.stats.restarts += 1;
    let Some(worker) = world.workers.get_mut(&node) else {
        return Ok(());
    };
    if worker.up {
        return Ok(());
    }
    worker.store = Arc::new(Mutex::new(SegmentStore::open(
        &worker.directory,
        fixed_cipher()?,
    )?));
    worker.up = true;
    worker.routed = leader.sequencer.map(|sequencer| Routed {
        generation: leader.generation,
        sequencer,
    });
    Ok(())
}

async fn leader_loop(world: Shared, until: Instant) -> Result {
    while Instant::now() < until {
        let pause = lock(&world).rng.millis(50, 400);
        time::sleep(pause).await;
        let (down, faults, roll, pick) = {
            let mut world = lock(&world);
            let down: Vec<NodeId> = world
                .workers
                .iter()
                .filter(|(_, worker)| !worker.up)
                .map(|(node, _)| *node)
                .collect();
            let roll = world.rng.below(100);
            let pick = node_id(u128::from(world.rng.below(4)));
            (down, world.faults, roll, pick)
        };
        if faults && roll < 10 && down.len() < 2 {
            take_down(&world, pick);
        } else if roll < 25 {
            for node in down {
                bring_up(&world, node)?;
            }
        }

        let stuck = current(&world).is_none();
        let roll = lock(&world).rng.below(100);
        if roll < 20 || (stuck && roll < 60) {
            move_log(&world);
        }
    }
    Ok(())
}

async fn client_loop(world: Shared, until: Instant) {
    while Instant::now() < until {
        let pause = lock(&world).rng.millis(2, 20);
        time::sleep(pause).await;
        if let Some(sequencer) = current(&world) {
            append_one(&world, &sequencer).await;
        }
    }
}

async fn snapshot_loop(world: Shared, until: Instant) {
    while Instant::now() < until {
        let pause = lock(&world).rng.millis(200, 900);
        time::sleep(pause).await;
        if let Some(sequencer) = current(&world) {
            snapshot_and_trim(&world, &sequencer).await;
        }
    }
}

async fn run_seed(seed: u64) -> Result<Stats> {
    let mut directories = Vec::new();
    let mut workers = BTreeMap::new();
    for index in 0..WORKERS {
        // Memory, where it exists, since the simulation syncs every append.
        let memory = Path::new("/dev/shm");
        let directory = if memory.is_dir() {
            tempfile::tempdir_in(memory)?
        } else {
            tempfile::tempdir()?
        };
        let path = directory.path().to_owned();
        directories.push(directory);
        workers.insert(
            node_id(index),
            Worker {
                directory: path.clone(),
                store: Arc::new(Mutex::new(SegmentStore::open(&path, fixed_cipher()?)?)),
                routed: None,
                up: true,
                sequencer: None,
                tasks: Vec::new(),
            },
        );
    }
    let world: Shared = Arc::new(Mutex::new(World {
        workers,
        rng: Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1),
        faults: true,
        loss: 5 + seed % 4 * 8,
        leader: Leader::default(),
        acknowledged: BTreeMap::new(),
        violations: Vec::new(),
        stats: Stats::default(),
        written: 0,
    }));

    move_log(&world);
    let until = Instant::now() + FAULTS_TIMEOUT;
    let clients = [
        task::spawn_local(client_loop(Arc::clone(&world), until)),
        task::spawn_local(client_loop(Arc::clone(&world), until)),
        task::spawn_local(snapshot_loop(Arc::clone(&world), until)),
    ];
    leader_loop(Arc::clone(&world), until).await?;
    for client in clients {
        let _ = client.await;
    }

    // Faults stop: every worker comes back, the log moves once more, and
    // appends complete.
    lock(&world).faults = false;
    let nodes: Vec<NodeId> = lock(&world).workers.keys().copied().collect();
    for node in &nodes {
        bring_up(&world, *node)?;
    }
    move_log(&world);
    let calm = Instant::now() + RECOVERY_TIMEOUT;
    let mut completed = 0;
    while Instant::now() < calm && completed < 5 {
        time::sleep(Duration::from_millis(50)).await;
        if let Some(sequencer) = current(&world)
            && append_one(&world, &sequencer).await
        {
            completed += 1;
        }
    }
    if completed < 5 {
        violation(
            &world,
            format!("only {completed} of 5 appends completed once faults stopped"),
        );
    }

    // Every replica's committed prefix holds what was acknowledged, and the
    // same entries as the others.
    let stores: Vec<(NodeId, Arc<Mutex<SegmentStore>>)> = lock(&world)
        .workers
        .iter()
        .map(|(node, worker)| (*node, Arc::clone(&worker.store)))
        .collect();
    let mut prefixes: BTreeMap<u64, (u64, Vec<u8>)> = BTreeMap::new();
    for (node, store) in &stores {
        let store = lock(store);
        let committed = store.state().committed;
        check_store(&world, *node, &store, committed, "at the end");
        for entry in store.read(store.first(), committed, usize::MAX, u64::MAX)? {
            let held = (entry.generation, entry.data.clone());
            if let Some(other) = prefixes.insert(entry.index, held.clone())
                && other != held
            {
                violation(
                    &world,
                    format!("replicas disagree on committed entry {}", entry.index),
                );
            }
        }
    }

    for node in &nodes {
        take_down(&world, *node);
    }
    let mut world = lock(&world);
    if let Some(first) = world.violations.first() {
        return Err(format!("seed {seed}: {first}").into());
    }
    let stats = mem::take(&mut world.stats);
    drop(world);
    drop(directories);
    Ok(stats)
}

fn play(seed: u64, mutation: Mutation) -> Result<Stats> {
    mutation::set(mutation);
    let runtime = runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()?;
    let local = task::LocalSet::new();
    let result = local.block_on(&runtime, run_seed(seed));
    mutation::set(Mutation::None);
    result
}

#[test]
fn test_no_acknowledged_entry_is_lost_across_moves_losses_restarts_and_trims() -> Result {
    let mut totals = Stats::default();
    for seed in 1..=SEEDS {
        let stats = play(seed, Mutation::None)?;
        totals.acknowledged += stats.acknowledged;
        totals.failed += stats.failed;
        totals.generations += stats.generations;
        totals.served += stats.served;
        totals.snapshots += stats.snapshots;
        totals.restarts += stats.restarts;
    }

    // The schedules reach the cases the test is for.
    assert!(totals.acknowledged > 2000, "{totals:?}");
    assert!(totals.failed > 50, "{totals:?}");
    assert!(totals.served > 300, "{totals:?}");
    assert!(totals.snapshots > 100, "{totals:?}");
    assert!(totals.restarts > 100, "{totals:?}");
    Ok(())
}

// Each weakened rule loses an acknowledged entry, or breaks another check,
// in some seed.
fn caught(mutation: Mutation) -> bool {
    (1..=MUTATION_SEEDS).any(|seed| play(seed, mutation).is_err())
}

#[test]
fn test_acknowledging_at_one_replica_is_caught() {
    assert!(caught(Mutation::AckOne));
}

#[test]
fn test_a_claim_that_skips_previous_is_caught() {
    assert!(caught(Mutation::SkipPrevious));
}

#[test]
fn test_a_trim_past_the_snapshot_is_caught() {
    assert!(caught(Mutation::TrimPastSnapshot));
}

#[test]
fn test_adopting_the_highest_index_is_caught() {
    assert!(caught(Mutation::HighestIndex));
}

#[test]
fn test_messages_round_trip() -> Result {
    let entry = |index| Entry {
        index,
        generation: 3,
        data: vec![u8::try_from(index).unwrap_or_default(); 5],
    };
    let snapshot = SnapshotMeta {
        index: 4,
        generation: 2,
        size_bytes: 3,
        digest: ContentDigest::of(b"abc"),
        meta: serde_json::json!({"epoch": 2}),
    };
    let requests = [
        Request::Claim {
            log: LOG.to_owned(),
            generation: 3,
        },
        Request::Append {
            log: LOG.to_owned(),
            generation: 3,
            prev: Some(Position {
                index: 4,
                generation: 2,
            }),
            entries: vec![entry(5), entry(6)],
            committed: 4,
            end: 4,
        },
        Request::Install {
            log: LOG.to_owned(),
            generation: 3,
            snapshot: snapshot.clone(),
            keep: 2,
            offset: 0,
            data: b"abc".to_vec(),
            last: true,
        },
        Request::Trim {
            log: LOG.to_owned(),
            generation: 3,
            through: 4,
        },
    ];
    for request in requests {
        assert_eq!(Request::decode(&request.encode()?)?, request);
    }
    let replies = [
        Reply::Entries {
            entries: vec![entry(1), entry(2)],
        },
        Reply::Diverged {
            last: None,
            committed: 2,
            log_generation: 1,
        },
        Reply::Snapshot {
            snapshot,
            offset: 0,
            data: b"abc".to_vec(),
        },
        Reply::Refused { generation: 9 },
    ];
    for reply in replies {
        assert_eq!(Reply::decode(&reply.encode()?)?, reply);
    }
    Ok(())
}

// What a scripted replica does with a request instead of serving it.
type Script = Box<dyn Fn(NodeId, &Request) -> Option<Result<Reply, Error>> + Send>;

// The replicas of a log at one generation, without a network: each serves a
// request at once, unless the script answers it.
struct Replicas {
    route: SegmentRoute,

    stores: BTreeMap<NodeId, Arc<Mutex<SegmentStore>>>,

    script: Mutex<Script>,

    _directories: Vec<tempfile::TempDir>,
}

impl Peers<Request, Reply> for Replicas {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_, Reply> {
        let scripted = lock(&self.script)(node, &request);
        let reply = scripted.unwrap_or_else(|| {
            replica::serve(
                &mut lock(&self.stores[&node]),
                self.route.routed(),
                self.route.sequencer,
                &request,
            )
        });
        Box::pin(async move { reply })
    }
}

impl Replicas {
    fn create(generation: u64) -> Result<Self> {
        let mut stores = BTreeMap::new();
        let mut directories = Vec::new();
        for index in 0..3 {
            let directory = tempfile::tempdir()?;
            let store = SegmentStore::open(directory.path(), fixed_cipher()?)?;
            stores.insert(node_id(index), Arc::new(Mutex::new(store)));
            directories.push(directory);
        }
        Ok(Self {
            route: SegmentRoute {
                log: LOG.to_owned(),
                generation,
                sequencer: node_id(0),
                replicas: stores.keys().copied().collect(),
                previous: Vec::new(),
                keep_snapshots: 1,
            },
            stores,
            script: Mutex::new(Box::new(|_, _| None)),
            _directories: directories,
        })
    }

    fn store(&self, index: u128) -> &Arc<Mutex<SegmentStore>> {
        &self.stores[&node_id(index)]
    }

    fn script(
        &self,
        script: impl Fn(NodeId, &Request) -> Option<Result<Reply, Error>> + Send + 'static,
    ) {
        *lock(&self.script) = Box::new(script);
    }

    async fn start(self: &Arc<Self>) -> Result<Sequencer> {
        let peers: Arc<dyn Peers<Request, Reply>> = Arc::<Self>::clone(self);
        Ok(Sequencer::start(
            self.route.clone(),
            self.route.sequencer,
            Arc::clone(self.store(0)),
            peers,
        )
        .await?)
    }
}

fn down() -> Result<Reply, Error> {
    Err(Error::busy("the worker is down"))
}

fn write_snapshot(
    store: &Mutex<SegmentStore>,
    index: u64,
    generation: u64,
) -> Result<SnapshotMeta> {
    let data = b"state";
    lock(store).write_snapshot_part(0, data)?;
    Ok(SnapshotMeta {
        index,
        generation,
        size_bytes: len_u64(data.len()),
        digest: ContentDigest::of(data),
        meta: serde_json::Value::Null,
    })
}

#[tokio::test(start_paused = true)]
async fn test_part_of_an_adopted_log_on_a_majority_is_not_committed() -> Result {
    let replicas = Arc::new(Replicas::create(2)?);
    {
        let mut store = lock(replicas.store(0));
        store.accept(1)?;
        let entries: Vec<Entry> = (1..=4)
            .map(|index| Entry {
                index,
                generation: 1,
                data: b"tail".to_vec(),
            })
            .collect();
        store.append(1, None, &entries, 0, 4)?;
    }
    // One replica takes half of the log and fails, the other is down.
    replicas.script(|node, request| match request {
        _ if node == node_id(2) => Some(down()),
        Request::Append { entries, .. } if entries.len() == 4 => {
            Some(Ok(Reply::Appended { through: 2 }))
        }
        Request::Append { .. } => Some(down()),
        _ => None,
    });
    assert!(replicas.start().await.is_err());
    assert_eq!(lock(replicas.store(0)).state().committed, 0);

    replicas.script(|_, _| None);
    let sequencer = replicas.start().await?;
    assert_eq!((sequencer.end(), sequencer.committed()), (4, 4));
    Ok(())
}

// Generation 1 left its second entry on worker 1 alone. Generation 2 adopted
// the log without it, and wrote its own second entry on worker 0 alone.
// Generation 3 adopted worker 1's log, which commits it, and lost worker 0.
// Returns the second entry that generation 4 serves.
async fn adopted_second() -> Result<Vec<u8>> {
    let entry = |index, generation, data: &[u8]| Entry {
        index,
        generation,
        data: data.to_vec(),
    };
    let first = entry(1, 1, b"first");
    let after = |index| {
        Some(Position {
            index,
            generation: 1,
        })
    };
    let replicas = Arc::new(Replicas::create(4)?);
    {
        let mut store = lock(replicas.store(0));
        store.accept(1)?;
        store.append(1, None, slice::from_ref(&first), 0, 1)?;
        store.accept(2)?;
        store.append(2, after(1), &[entry(2, 2, b"abandoned")], 0, 1)?;
    }
    {
        let mut store = lock(replicas.store(1));
        store.accept(1)?;
        store.append(1, None, &[first, entry(2, 1, b"committed")], 0, 2)?;
        store.accept(3)?;
        store.append(3, after(2), &[], 2, 2)?;
    }
    replicas.script(|node, _| {
        if node == node_id(2) {
            Some(down())
        } else {
            None
        }
    });
    let _sequencer = replicas.start().await?;
    let mut entries = lock(replicas.store(0)).read(2, 2, usize::MAX, u64::MAX)?;
    Ok(entries.pop().ok_or("the log lost its second entry")?.data)
}

#[tokio::test(start_paused = true)]
async fn test_a_claim_adopts_by_the_log_generation_not_the_last_entrys() -> Result {
    assert_eq!(adopted_second().await?, b"committed");

    mutation::set(Mutation::LastEntry);
    let weakened = adopted_second().await;
    mutation::set(Mutation::None);
    assert_eq!(weakened?, b"abandoned");
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_waiting_append_fails_once_its_generation_is_refused() -> Result {
    let replicas = Arc::new(Replicas::create(1)?);
    let sequencer = replicas.start().await?;
    replicas.script(|_, request| match request {
        Request::Confirm { .. } => Some(Ok(Reply::Refused { generation: 2 })),
        _ => Some(down()),
    });
    let placed = sequencer.append(|_| Ok(((), vec![b"entry".to_vec()])))?;
    let started = Instant::now();
    let (waited, confirmed) = tokio::join!(
        sequencer.wait(placed.last, started + Duration::from_secs(30)),
        sequencer.confirm()
    );
    assert!(waited.is_err_and(|error| error.to_string().contains("moved to generation 2")));
    assert!(confirmed.is_err());
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        sequencer
            .append(|_| Ok(((), vec![b"entry".to_vec()])))
            .is_err()
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_seed_that_reached_no_majority_is_finished_by_a_retry() -> Result {
    let replicas = Arc::new(Replicas::create(1)?);
    let sequencer = replicas.start().await?;
    let snapshot = write_snapshot(replicas.store(0), 7, 1)?;
    replicas.script(|_, _| Some(down()));
    assert!(sequencer.seed(&snapshot).await.is_err());
    assert_eq!(sequencer.committed(), 0);

    replicas.script(|_, _| None);
    sequencer.seed(&snapshot).await?;
    assert_eq!(sequencer.committed(), 7);
    let held = replicas
        .stores
        .values()
        .filter(|store| lock(store).last_index() == 7)
        .count();
    assert!(held >= 2, "{held} replicas hold the snapshot");
    let placed = sequencer.append(|_| Ok(((), vec![b"next".to_vec()])))?;
    assert_eq!(placed.first, 8);
    sequencer
        .wait(8, Instant::now() + Duration::from_secs(5))
        .await?;

    let other = SnapshotMeta {
        index: 9,
        ..snapshot
    };
    assert!(sequencer.seed(&other).await.is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn test_a_snapshot_that_reached_no_majority_is_sent_again_by_a_retry() -> Result {
    let replicas = Arc::new(Replicas::create(1)?);
    let sequencer = replicas.start().await?;
    let placed = sequencer.append(|_| Ok(((), vec![b"entry".to_vec()])))?;
    sequencer
        .wait(placed.last, Instant::now() + Duration::from_secs(5))
        .await?;
    let snapshot = write_snapshot(replicas.store(0), 1, 1)?;
    replicas.script(|_, request| {
        if matches!(request, Request::Install { .. }) {
            Some(down())
        } else {
            None
        }
    });
    assert!(sequencer.commit_snapshot(&snapshot).await.is_err());

    replicas.script(|_, _| None);
    sequencer.commit_snapshot(&snapshot).await?;
    let held = replicas
        .stores
        .values()
        .filter(|store| lock(store).snapshot() == Some(&snapshot))
        .count();
    assert!(held >= 2, "{held} replicas hold the snapshot");
    Ok(())
}
