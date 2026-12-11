// A deterministic simulation of one shard's replicas, after the one that
// checks workerd's cluster mode (`src/workerd/server/cluster/dst.rs`): four
// workers on one thread, a network whose every message the seeded schedule
// delivers, delays, or loses, owners and replica sets that the leader changes
// while commits and claims are on their way, and workers that restart. Each
// commit writes one page that records the generation and sequence that wrote
// it, so a file's pages are the history of the commits it holds.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use capsid_core::{testing::Result, uuid::Uuid};
use capsid_host::StateRoot;
use capsid_model::{DurableClassId, NodeId};
use capsid_protocol::durable::Page;

use super::*;
use crate::shard::{Applied, object_name};

const SHARD: u16 = 0;

const PAGE_SIZE: u32 = 512;

const LIMIT: u64 = 1 << 30;

const KEYS: [&str; 3] = ["alpha", "beta", "gamma"];

// A key's commits stop here, so its file stays small.
const MAX_SEQUENCE: u64 = 200;

const STEPS: usize = 3000;

const SEEDS: u64 = 40;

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

    fn below(&mut self, count: usize) -> usize {
        let count = u64::try_from(count).unwrap_or(u64::MAX).max(1);
        usize::try_from(self.next() % count).unwrap_or_default()
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }
}

// What a worker's routes say of the shard.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Route {
    generation: u64,

    owner: Option<NodeId>,

    replicas: Vec<NodeId>,

    previous: Vec<NodeId>,
}

struct Node {
    root: StateRoot,

    store: ShardStore,

    route: Route,

    // The generation this worker last finished a claim at.
    claimed: Option<u64>,
}

enum Body {
    Request(Request),

    // `None` is a reply that never came: the request or its answer was lost.
    Reply(Option<Reply>),
}

struct Envelope {
    from: NodeId,

    to: NodeId,

    job: usize,

    body: Body,
}

struct Copying {
    transfer: Transfer,

    waiting: usize,

    copied: BTreeSet<NodeId>,
}

enum Phase {
    Asking,

    Fetching(Transfer),

    Copying(Copying),
}

enum Job {
    Commit {
        node: NodeId,
        key: &'static str,
        version: Version,
        round: CommitRound,
        // Started after a claim at a newer generation finished.
        late: bool,
        done: bool,
    },
    Claim {
        node: NodeId,
        route: Route,
        round: ClaimRound,
        phase: Phase,
        transfers: VecDeque<Transfer>,
        done: bool,
    },
}

#[derive(Debug, Default)]
struct Stats {
    acknowledged: usize,

    unacknowledged: usize,

    copies: usize,

    claims: usize,

    moves: usize,
}

struct World {
    _directory: tempfile::TempDir,

    class: DurableClassId,

    rng: Rng,

    // Whether answers get lost on their own.
    lossy: bool,

    ids: Vec<NodeId>,

    nodes: BTreeMap<NodeId, Node>,

    leader: Route,

    network: Vec<Envelope>,

    // Replies of requests a worker sent to itself.
    local: VecDeque<(usize, NodeId, Option<Reply>)>,

    jobs: Vec<Job>,

    // Every version of each key that a commit was acknowledged at.
    acknowledged: BTreeMap<&'static str, Vec<Version>>,

    // The newest generation a claim finished at.
    claimed: u64,

    stats: Stats,
}

fn node_id(index: u128) -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(index + 1))
}

// The page a commit writes: the generation and sequence that wrote it.
fn page(version: Version) -> Page {
    let mut data = vec![0; 512];
    data[..8].copy_from_slice(&version.generation.to_be_bytes());
    data[8..16].copy_from_slice(&version.sequence.to_be_bytes());
    Page {
        number: u32::try_from(version.sequence).unwrap_or(u32::MAX),
        data,
    }
}

// The alarm a commit sets, so the alarm index can be checked against the
// version each replica holds.
fn alarm_of(version: Version) -> u64 {
    version.generation * 1_000_000 + version.sequence
}

// The commits a file holds, as the generation that wrote each sequence.
fn history(data: &[u8]) -> BTreeMap<u64, u64> {
    data.as_chunks::<512>()
        .0
        .iter()
        .filter_map(|page| {
            let generation = u64::from_be_bytes(page[..8].try_into().ok()?);
            let sequence = u64::from_be_bytes(page[8..16].try_into().ok()?);
            Some((sequence, generation))
        })
        .collect()
}

impl World {
    fn create(seed: u64) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let class = DurableClassId::from_uuid(Uuid::from_u128(u128::from(seed) + 100));
        let ids: Vec<NodeId> = (0..4).map(node_id).collect();
        let mut nodes = BTreeMap::new();
        for (index, id) in ids.iter().enumerate() {
            let root = StateRoot::new(directory.path().join(format!("worker-{index}")));
            std::fs::create_dir(&*root)?;
            let store = ShardStore::open(&root, class, SHARD)?;
            nodes.insert(
                *id,
                Node {
                    root,
                    store,
                    route: Route::default(),
                    claimed: None,
                },
            );
        }

        let leader = Route {
            generation: 1,
            owner: Some(ids[0]),
            replicas: ids[..3].to_vec(),
            previous: Vec::new(),
        };
        let mut world = Self {
            _directory: directory,
            class,
            rng: Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1),
            lossy: true,
            ids,
            nodes,
            leader,
            network: Vec::new(),
            local: VecDeque::new(),
            jobs: Vec::new(),
            acknowledged: BTreeMap::new(),
            claimed: 0,
            stats: Stats::default(),
        };
        for id in world.ids.clone() {
            world.update_route(id)?;
        }
        Ok(world)
    }

    fn node(&mut self, id: NodeId) -> Result<&mut Node> {
        self.nodes
            .get_mut(&id)
            .ok_or_else(|| "an unknown worker".into())
    }

    // A request from `from` to `to`; one to itself is answered at once.
    fn send(&mut self, from: NodeId, to: NodeId, job: usize, request: Request) -> Result {
        if from == to {
            let reply = self.serve(from, to, &request)?;
            self.local.push_back((job, to, reply));
        } else {
            self.network.push(Envelope {
                from,
                to,
                job,
                body: Body::Request(request),
            });
        }
        Ok(())
    }

    fn serve(&mut self, from: NodeId, to: NodeId, request: &Request) -> Result<Option<Reply>> {
        let node = self.node(to)?;
        let (current, owner) = (node.route.generation, node.route.owner);
        let kept = node.route.replicas.contains(&to) || node.route.previous.contains(&to);
        if !kept {
            return Ok(None);
        }
        Ok(serve(&mut node.store, current, owner, from, request, LIMIT).ok())
    }

    fn deliver(&mut self, index: usize, lose: bool) -> Result {
        let envelope = self.network.swap_remove(index);
        match envelope.body {
            Body::Request(request) => {
                let reply = if lose {
                    None
                } else {
                    self.serve(envelope.from, envelope.to, &request)?
                };
                // A lost answer is the same to the sender as a lost request,
                // though the replica may have taken it.
                let reply = if self.lossy && self.rng.chance(5) {
                    None
                } else {
                    reply
                };
                self.network.push(Envelope {
                    from: envelope.to,
                    to: envelope.from,
                    job: envelope.job,
                    body: Body::Reply(reply),
                });
            }
            Body::Reply(reply) => {
                let reply = if lose { None } else { reply };
                self.receive(envelope.job, envelope.from, reply)?;
            }
        }
        self.pump()
    }

    fn pump(&mut self) -> Result {
        while let Some((job, from, reply)) = self.local.pop_front() {
            self.receive(job, from, reply)?;
        }
        Ok(())
    }

    fn receive(&mut self, job: usize, from: NodeId, reply: Option<Reply>) -> Result {
        match &mut self.jobs[job] {
            Job::Commit {
                node,
                key,
                version,
                round,
                late,
                ..
            } => {
                let (node, key, version, late) = (*node, *key, *version, *late);
                let next = round.receive(from, reply.as_ref());
                self.commit_step(job, node, key, version, late, next)
            }
            Job::Claim { done: true, .. } => Ok(()),
            Job::Claim { .. } => self.claim_step(job, from, reply),
        }
    }

    fn commit_step(
        &mut self,
        job: usize,
        node: NodeId,
        key: &'static str,
        version: Version,
        late: bool,
        next: Next,
    ) -> Result {
        match next {
            Next::Wait => Ok(()),
            Next::Copy(target) => {
                self.stats.copies += 1;
                let generation = self.node(node)?.route.generation;
                let copy = self.node(node)?.store.export(&object_name(key))?;
                match copy {
                    Some(copy) => self.send(
                        node,
                        target,
                        job,
                        Request::Install {
                            class: self.class,
                            shard: SHARD,
                            generation,
                            name: object_name(key),
                            copy: Arc::new(copy),
                        },
                    ),
                    None => {
                        self.local.push_back((job, target, None));
                        Ok(())
                    }
                }
            }
            Next::Done(outcome) => {
                if let Job::Commit { done, .. } = &mut self.jobs[job] {
                    *done = true;
                }
                if outcome == Outcome::Durable {
                    if late {
                        return Err(format!(
                            "commit {version:?} of {key} was acknowledged although a newer claim had finished before it started"
                        )
                        .into());
                    }
                    self.stats.acknowledged += 1;
                    self.acknowledged.entry(key).or_default().push(version);
                } else {
                    self.stats.unacknowledged += 1;
                }
                Ok(())
            }
        }
    }

    fn claim_step(&mut self, job: usize, from: NodeId, reply: Option<Reply>) -> Result {
        let Job::Claim {
            node,
            route,
            round,
            phase,
            transfers,
            done,
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        let (node, route) = (*node, route.clone());
        match phase {
            Phase::Asking => {
                round.receive(from, reply.as_ref());
                if !round.finished() {
                    return Ok(());
                }
                match round.plan() {
                    Ok(plan) => {
                        *transfers = plan.into();
                        self.next_transfer(job)
                    }
                    Err(_) => {
                        *done = true;
                        Ok(())
                    }
                }
            }
            Phase::Fetching(transfer) => {
                let transfer = transfer.clone();
                match reply {
                    Some(Reply::Fetched { copy: Some(copy) })
                        if copy.version == transfer.version =>
                    {
                        self.copy(job, node, &route, transfer, Arc::new(copy))
                    }
                    _ => {
                        *done = true;
                        Ok(())
                    }
                }
            }
            Phase::Copying(copying) => {
                if matches!(reply, Some(Reply::Installed)) {
                    copying.copied.insert(from);
                }
                copying.waiting -= 1;
                if copying.waiting > 0 {
                    return Ok(());
                }
                if copying
                    .transfer
                    .durable(node, round.replicas(), &copying.copied)
                {
                    self.next_transfer(job)
                } else {
                    *done = true;
                    Ok(())
                }
            }
        }
    }

    fn copy(
        &mut self,
        job: usize,
        node: NodeId,
        route: &Route,
        transfer: Transfer,
        copy: Arc<ObjectFile>,
    ) -> Result {
        if let Job::Claim { phase, .. } = &mut self.jobs[job] {
            *phase = Phase::Copying(Copying {
                transfer: transfer.clone(),
                waiting: transfer.targets.len(),
                copied: BTreeSet::new(),
            });
        }
        for target in &transfer.targets {
            self.send(
                node,
                *target,
                job,
                Request::Install {
                    class: self.class,
                    shard: SHARD,
                    generation: route.generation,
                    name: transfer.name.clone(),
                    copy: Arc::clone(&copy),
                },
            )?;
        }
        Ok(())
    }

    fn next_transfer(&mut self, job: usize) -> Result {
        let Job::Claim {
            node,
            route,
            transfers,
            phase,
            ..
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        let (node, route) = (*node, route.clone());
        let Some(transfer) = transfers.pop_front() else {
            return self.claimed(job);
        };

        if transfer.source == node {
            let copy = self.node(node)?.store.export(&transfer.name)?;
            return match copy {
                Some(copy) if copy.version == transfer.version => {
                    self.copy(job, node, &route, transfer, Arc::new(copy))
                }
                _ => {
                    self.fail(job);
                    Ok(())
                }
            };
        }

        *phase = Phase::Fetching(transfer.clone());
        self.send(
            node,
            transfer.source,
            job,
            Request::Fetch {
                class: self.class,
                shard: SHARD,
                generation: route.generation,
                name: transfer.name,
            },
        )
    }

    fn fail(&mut self, job: usize) {
        if let Job::Claim { done, .. } = &mut self.jobs[job] {
            *done = true;
        }
    }

    // A claim finished: every acknowledged commit of an older generation
    // must be in the claimant's files.
    fn claimed(&mut self, job: usize) -> Result {
        let Job::Claim {
            node, route, done, ..
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        *done = true;
        let (node, route) = (*node, route.clone());
        self.stats.claims += 1;
        self.claimed = self.claimed.max(route.generation);
        self.check(node, route.generation)?;
        let worker = self.node(node)?;
        if worker.route.generation == route.generation {
            worker.claimed = Some(route.generation);
        }
        // The worker tells the leader, which forgets the replicas before
        // the change.
        if !route.previous.is_empty() && self.leader.generation == route.generation {
            self.leader.previous.clear();
        }
        Ok(())
    }

    fn check(&mut self, node: NodeId, before: u64) -> Result {
        let alarms = self.node(node)?.store.alarms()?;
        for (key, versions) in self.acknowledged.clone() {
            let data = match self.node(node)?.store.export(&object_name(key))? {
                Some(copy) => {
                    // The index names the alarm of the version held.
                    let indexed = alarms
                        .iter()
                        .find(|alarm| alarm.key == key)
                        .map(|alarm| alarm.at);
                    if indexed != Some(alarm_of(copy.version)) {
                        return Err(format!(
                            "the alarm index has {indexed:?} for {key} at {:?}",
                            copy.version
                        )
                        .into());
                    }
                    copy.data
                }
                None => Vec::new(),
            };
            let held = history(&data);
            for version in versions
                .iter()
                .filter(|version| version.generation < before)
            {
                if held.get(&version.sequence) != Some(&version.generation) {
                    return Err(format!(
                        "the claim at generation {before} lost commit {version:?} of {key}: {held:?}"
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    fn update_route(&mut self, id: NodeId) -> Result {
        let route = self.leader.clone();
        let class = self.class;
        let node = self.node(id)?;
        if node.route.generation != route.generation {
            node.claimed = None;
        }
        // A worker that keeps no replica of the shard deletes it.
        if !route.replicas.contains(&id) && !route.previous.contains(&id) {
            let store =
                std::mem::replace(&mut node.store, ShardStore::open(&node.root, class, SHARD)?);
            store.remove_shard()?;
            node.store = ShardStore::open(&node.root, class, SHARD)?;
        }
        node.route = route;
        Ok(())
    }

    // The leader gives the shard a new generation and owner, and sometimes
    // other replicas.
    fn move_shard(&mut self) -> Result {
        self.stats.moves += 1;
        let owner = self.ids[self.rng.below(self.ids.len())];
        let old = self.leader.replicas.clone();
        let mut replicas = vec![owner];
        if self.rng.chance(60) {
            replicas.extend(old.iter().filter(|node| **node != owner));
        }
        while replicas.len() < 3 {
            let other = self.ids[self.rng.below(self.ids.len())];
            if !replicas.contains(&other) {
                replicas.push(other);
            }
        }
        replicas.truncate(3);
        let same = {
            let (mut a, mut b) = (replicas.clone(), old.clone());
            a.sort();
            b.sort();
            a == b
        };
        if self.leader.previous.is_empty() && !same {
            self.leader.previous = old;
        }
        self.leader.generation += 1;
        self.leader.owner = Some(owner);
        self.leader.replicas = replicas;
        self.update_route(owner)
    }

    fn start_claim(&mut self, id: NodeId) -> Result {
        let route = self.node(id)?.route.clone();
        let running = self
            .jobs
            .iter()
            .any(|job| matches!(job, Job::Claim { node, done: false, .. } if *node == id));
        if running || route.owner != Some(id) || self.node(id)?.claimed == Some(route.generation) {
            return Ok(());
        }
        let round = ClaimRound::new(id, &route.replicas, &route.previous);
        let targets = round.targets();
        let job = self.jobs.len();
        self.jobs.push(Job::Claim {
            node: id,
            route: route.clone(),
            round,
            phase: Phase::Asking,
            transfers: VecDeque::new(),
            done: false,
        });
        for target in targets {
            self.send(
                id,
                target,
                job,
                Request::Claim {
                    class: self.class,
                    shard: SHARD,
                    generation: route.generation,
                },
            )?;
        }
        self.pump()
    }

    // A commit from a worker that believes it owns the shard, as
    // `Shards::commit` makes it.
    fn start_commit(&mut self, id: NodeId, key: &'static str) -> Result {
        let class = self.class;
        let late = self.claimed;
        let node = self.node(id)?;
        let route = node.route.clone();
        if route.owner != Some(id)
            || node.claimed != Some(route.generation)
            || !route.previous.is_empty()
        {
            return Ok(());
        }
        if node
            .store
            .claim(route.generation, route.generation)
            .is_err()
        {
            return Ok(());
        }
        let base = node.store.version(&object_name(key))?;
        let version = Version {
            generation: route.generation,
            sequence: base.map_or(0, |base| base.sequence) + 1,
        };
        if version.sequence > MAX_SEQUENCE {
            return Ok(());
        }
        let commit = Arc::new(Commit {
            class,
            shard: SHARD,
            generation: version.generation,
            key: key.to_owned(),
            sequence: version.sequence,
            page_size: PAGE_SIZE,
            size_pages: u32::try_from(version.sequence)?,
            pages: vec![page(version)],
            alarm: Some(alarm_of(version)),
        });
        if node.store.apply(&commit, base, LIMIT)? != Applied::Applied {
            return Err("an owner's own copy was behind".into());
        }
        let mut round = CommitRound::new(id, &route.replicas);
        let next = round.receive(id, Some(&Reply::Applied));
        let targets = round.targets();
        let job = self.jobs.len();
        self.jobs.push(Job::Commit {
            node: id,
            key,
            version,
            round,
            late: late > version.generation,
            done: false,
        });
        for target in targets.into_iter().filter(|target| *target != id) {
            self.send(
                id,
                target,
                job,
                Request::Apply {
                    base,
                    commit: Arc::clone(&commit),
                },
            )?;
        }
        self.commit_step(job, id, key, version, late > version.generation, next)?;
        self.pump()
    }

    fn committing(&self, id: NodeId, key: &str) -> bool {
        self.jobs.iter().any(|job| {
            matches!(job, Job::Commit { node, key: k, done: false, .. } if *node == id && *k == key)
        })
    }

    fn step(&mut self) -> Result {
        let roll = self.rng.below(100);
        let id = self.ids[self.rng.below(self.ids.len())];
        match roll {
            0..=56 if !self.network.is_empty() => {
                let index = self.rng.below(self.network.len());
                self.deliver(index, false)
            }
            57..=61 if !self.network.is_empty() => {
                let index = self.rng.below(self.network.len());
                self.deliver(index, true)
            }
            0..=79 => {
                let key = KEYS[self.rng.below(KEYS.len())];
                if self.committing(id, key) {
                    return Ok(());
                }
                self.start_commit(id, key)
            }
            80..=85 => self.start_claim(id),
            86 => self.move_shard(),
            87..=98 => self.update_route(id),
            _ => {
                // A restart forgets what the worker claimed, and keeps its
                // files.
                let class = self.class;
                let node = self.node(id)?;
                node.store = ShardStore::open(&node.root, class, SHARD)?;
                node.claimed = None;
                Ok(())
            }
        }
    }

    // Delivers everything still on its way, without losses.
    fn drain(&mut self) -> Result {
        let lossy = std::mem::replace(&mut self.lossy, false);
        while !self.network.is_empty() {
            let index = self.rng.below(self.network.len());
            self.deliver(index, false)?;
        }
        self.lossy = lossy;
        Ok(())
    }

    // With every route current and no losses, the owner claims, commits to
    // every key, and the replicas end equal.
    fn heal(&mut self) -> Result {
        self.drain()?;
        // A last move with the same owner and replicas makes the owner claim
        // again with every worker up.
        self.leader.generation += 1;
        let owner = self.leader.owner.ok_or("the shard has no owner")?;
        for _ in 0..4 {
            for id in self.ids.clone() {
                self.update_route(id)?;
            }
            self.start_claim(owner)?;
            self.drain()?;
            let generation = self.leader.generation;
            if self.node(owner)?.claimed == Some(generation) && self.leader.previous.is_empty() {
                break;
            }
        }
        for id in self.ids.clone() {
            self.update_route(id)?;
        }
        let generation = self.leader.generation;
        if self.node(owner)?.claimed != Some(generation) {
            return Err("the owner could not claim the shard with every worker up".into());
        }
        // The last claim saw every acknowledged commit, its own generation's
        // none.
        self.check(owner, u64::MAX)?;

        for key in KEYS {
            let before = self.stats.acknowledged;
            self.start_commit(owner, key)?;
            self.drain()?;
            if self.stats.acknowledged == before
                && self
                    .node(owner)?
                    .store
                    .version(&object_name(key))?
                    .is_none_or(|version| version.sequence < MAX_SEQUENCE)
            {
                return Err(format!("a commit to {key} failed with every worker up").into());
            }
        }

        for key in KEYS {
            let mut copies = Vec::new();
            for id in self.leader.replicas.clone() {
                copies.push(self.node(id)?.store.export(&object_name(key))?);
            }
            if copies.windows(2).any(|pair| pair[0] != pair[1]) {
                return Err(format!("the replicas of {key} differ after they caught up").into());
            }
        }
        self.check(owner, u64::MAX)
    }
}

fn run(seed: u64) -> Result<Stats, String> {
    let mut world = World::create(seed).map_err(|error| format!("seed {seed}: {error}"))?;
    for step in 0..STEPS {
        world
            .step()
            .map_err(|error| format!("seed {seed}, step {step}: {error}"))?;
    }
    world
        .heal()
        .map_err(|error| format!("seed {seed}, healing: {error}"))?;
    Ok(world.stats)
}

#[test]
fn test_no_acknowledged_commit_is_lost_across_owner_changes_losses_and_restarts() -> Result {
    // Each seed is its own world; they run side by side, since most of the
    // time goes to syncing files.
    let results: Vec<Result<Stats, String>> = std::thread::scope(|scope| {
        let runs: Vec<_> = (1..=SEEDS)
            .map(|seed| scope.spawn(move || run(seed)))
            .collect();
        runs.into_iter()
            .map(|run| {
                run.join()
                    .unwrap_or_else(|_| Err("a seed panicked".to_owned()))
            })
            .collect()
    });
    let mut totals = Stats::default();
    for result in results {
        let stats = result?;
        totals.acknowledged += stats.acknowledged;
        totals.unacknowledged += stats.unacknowledged;
        totals.copies += stats.copies;
        totals.claims += stats.claims;
        totals.moves += stats.moves;
    }

    // The schedules reach the cases the test is for.
    assert!(totals.acknowledged > 2000, "{totals:?}");
    assert!(totals.unacknowledged > 200, "{totals:?}");
    assert!(totals.copies > 200, "{totals:?}");
    assert!(totals.claims > 300, "{totals:?}");
    assert!(totals.moves > 800, "{totals:?}");
    Ok(())
}

// One replica set, written by hand: the old owner's commits after the new
// owner's claim are refused, and a replica that missed commits catches up.
#[test]
fn test_an_old_owner_is_fenced_and_a_behind_replica_catches_up() -> Result {
    let mut world = World::create(7)?;
    world.lossy = false;
    let [a, b, c, _] = [world.ids[0], world.ids[1], world.ids[2], world.ids[3]];
    world.start_claim(a)?;
    world.drain()?;
    assert_eq!(world.node(a)?.claimed, Some(1));

    // C misses the first two commits of alpha.
    for _ in 0..2 {
        world.start_commit(a, "alpha")?;
        let index = world
            .network
            .iter()
            .position(|envelope| envelope.to == c)
            .ok_or("no commit for c")?;
        world.deliver(index, true)?;
        world.drain()?;
    }
    assert_eq!(world.acknowledged["alpha"].len(), 2);
    assert!(
        world
            .node(c)?
            .store
            .version(&object_name("alpha"))?
            .is_none()
    );

    // The third reaches C as a whole copy.
    world.start_commit(a, "alpha")?;
    world.drain()?;
    let expected = world.node(a)?.store.export(&object_name("alpha"))?;
    assert_eq!(
        world.node(c)?.store.export(&object_name("alpha"))?,
        expected
    );
    assert!(world.stats.copies >= 1);

    // B takes over and claims at B and C; A's routes still name it.
    world.leader.generation = 2;
    world.leader.owner = Some(b);
    world.leader.replicas = vec![b, a, c];
    world.update_route(b)?;
    world.update_route(c)?;
    world.start_claim(b)?;
    let to_a: Vec<usize> = (0..world.network.len())
        .filter(|index| world.network[*index].to == a)
        .collect();
    for index in to_a.into_iter().rev() {
        world.deliver(index, true)?;
    }
    world.drain()?;
    assert_eq!(world.node(b)?.claimed, Some(2));

    // A's next commit is refused by both other replicas.
    let before = world.stats.acknowledged;
    world.start_commit(a, "alpha")?;
    world.drain()?;
    assert_eq!(world.stats.acknowledged, before);
    assert_eq!(world.stats.unacknowledged, 1);

    // B's commit follows the third, not A's refused fourth.
    world.start_commit(b, "alpha")?;
    world.drain()?;
    let held = history(
        &world
            .node(b)?
            .store
            .export(&object_name("alpha"))?
            .ok_or("b holds nothing")?
            .data,
    );
    assert_eq!(held, BTreeMap::from([(1, 1), (2, 1), (3, 1), (4, 2)]));
    Ok(())
}

#[test]
fn test_messages_round_trip() -> Result {
    let class = DurableClassId::new();
    let commit = Arc::new(Commit {
        class,
        shard: 2,
        generation: 3,
        key: "k".to_owned(),
        sequence: 1,
        page_size: PAGE_SIZE,
        size_pages: 1,
        pages: vec![page(Version {
            generation: 3,
            sequence: 1,
        })],
        alarm: Some(1_700_000_000_000),
    });
    let copy = Arc::new(ObjectFile {
        version: Version {
            generation: 3,
            sequence: 4,
        },
        page_size: PAGE_SIZE,
        key: "k".to_owned(),
        alarm: Some(1_700_000_000_000),
        data: vec![5; 1024],
    });
    for request in [
        Request::Claim {
            class,
            shard: 2,
            generation: 3,
        },
        Request::Apply { base: None, commit },
        Request::Install {
            class,
            shard: 2,
            generation: 3,
            name: object_name("k"),
            copy: Arc::clone(&copy),
        },
        Request::Fetch {
            class,
            shard: 2,
            generation: 3,
            name: object_name("k"),
        },
    ] {
        assert_eq!(Request::decode(&request.encode()?)?, request);
    }

    for reply in [
        Reply::Claimed {
            objects: BTreeMap::from([(object_name("k"), copy.version)]),
        },
        Reply::Applied,
        Reply::Behind,
        Reply::Installed,
        Reply::Fetched {
            copy: Some((*copy).clone()),
        },
        Reply::Fetched { copy: None },
        Reply::Refused { generation: 9 },
        Reply::Stale { generation: 1 },
    ] {
        assert_eq!(Reply::decode(&reply.encode()?)?, reply);
    }
    Ok(())
}
