// A deterministic simulation of one shard's replicas, after the one that
// checks workerd's cluster mode (`src/workerd/server/cluster/dst.rs`): four
// workers on one thread, a network whose every message the seeded schedule
// delivers, delays, or loses, owners and replica sets that the leader changes
// while commits and claims are on their way, and workers that restart. Each
// commit writes one page that records the version that wrote it, so a file's
// pages are the history of the commits it holds.
//
// It runs in both fencings. With `Fencing::Shard` one owner writes every
// key. With `Fencing::Key` each key's sandbox runs on a worker the leader
// picks and moves, at a generation of the key's own, and the shard's first
// replica copies it to new replicas. A worker there also tries to write keys
// whose sandboxes run elsewhere.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs, mem, thread,
};

use capsid_core::{
    testing::{Result, Rng},
    uuid::Uuid,
};
use capsid_host::StateRoot;
use capsid_model::{DurableClassId, NodeId, ProjectId, private_network::Fencing, time::UnixMillis};
use capsid_protocol::durable::Page;

use super::*;
use crate::{
    seat::Message,
    shard::{Applied, Writer, object_name, remove_others},
};

const SHARD: u16 = 0;

const PAGE_SIZE: u32 = 512;

const LIMIT: u64 = 1 << 30;

const KEYS: [&str; 3] = ["alpha", "beta", "gamma"];

// A key's commits stop here, so its file stays small.
const MAX_SEQUENCE: u64 = 200;

const STEPS: usize = 3000;

const SEEDS: u64 = 40;

// What a worker's routes say of the shard, and with key fencing, where each
// key's sandbox runs and at which generation of the key.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Route {
    generation: u64,

    owner: Option<NodeId>,

    replicas: Vec<NodeId>,

    previous: Vec<NodeId>,

    seats: BTreeMap<&'static str, (NodeId, u64)>,
}

impl Route {
    fn keeper(&self, fencing: Fencing) -> Option<NodeId> {
        match fencing {
            Fencing::Shard => self.owner,
            Fencing::Key => self.replicas.first().copied(),
        }
    }
}

// A key's object as the worker of its sandbox last claimed or committed it.
#[derive(Debug, Clone, Copy)]
struct Held {
    writer: Writer,

    shard_generation: u64,

    version: Option<Version>,
}

struct Node {
    root: StateRoot,

    store: ShardStore,

    route: Route,

    // The generation this worker last finished a claim of the whole shard at.
    claimed: Option<u64>,

    held: BTreeMap<&'static str, Held>,
}

enum Body {
    // With the seat that its worker showed for it.
    Request(Request, Option<KeySeat>),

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
        // The worker that must hold every object after the claim; none for
        // a key's sandbox.
        local: Option<NodeId>,
        // The key whose object a sandbox claims, with the claim's number.
        object: Option<(&'static str, Writer)>,
        route: Route,
        round: ClaimRound,
        phase: Box<Phase>,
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

    intrusions: usize,
}

struct World {
    _directory: tempfile::TempDir,

    class: DurableClassId,

    fencing: Fencing,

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

    // The newest generation a claim finished at; with key fencing, the
    // newest generation of each key whose claim finished.
    claimed: u64,

    claimed_keys: BTreeMap<&'static str, u64>,

    // The number of the last claim of a key's object.
    last_claim: u64,

    stats: Stats,
}

fn node_id(index: u128) -> NodeId {
    NodeId::from_uuid(Uuid::from_u128(index + 1))
}

fn unreached() -> Error {
    Error::busy("the replica did not answer")
}

// The page a commit writes: the version that wrote it.
fn page(version: Version) -> Page {
    let mut data = vec![0; 512];
    data[..8].copy_from_slice(&version.generation.to_be_bytes());
    data[8..16].copy_from_slice(&version.sequence.to_be_bytes());
    data[16..24].copy_from_slice(&version.claim.to_be_bytes());
    Page {
        number: u32::try_from(version.sequence).unwrap_or(u32::MAX),
        data,
    }
}

// The alarm a commit sets, so the alarm index can be checked against the
// version each replica holds.
fn alarm_of(version: Version) -> UnixMillis {
    UnixMillis::from_ms(version.generation * 1_000_000 + version.sequence)
}

// The commits a file holds, as the writer of each sequence.
fn history(data: &[u8]) -> BTreeMap<u64, Writer> {
    data.as_chunks::<512>()
        .0
        .iter()
        .filter_map(|page| {
            let generation = u64::from_be_bytes(page[..8].try_into().ok()?);
            let sequence = u64::from_be_bytes(page[8..16].try_into().ok()?);
            let claim = u64::from_be_bytes(page[16..24].try_into().ok()?);
            Some((sequence, Writer { generation, claim }))
        })
        .collect()
}

impl World {
    fn create(seed: u64, fencing: Fencing) -> Result<Self> {
        let directory = tempfile::tempdir()?;
        let class = DurableClassId::from_uuid(Uuid::from_u128(u128::from(seed) + 100));
        let ids: Vec<NodeId> = (0..4).map(node_id).collect();
        let mut nodes = BTreeMap::new();
        for (index, id) in ids.iter().enumerate() {
            let root = StateRoot::new(directory.path().join(format!("worker-{index}")));
            fs::create_dir(&*root)?;
            let store = ShardStore::open(&root, class, SHARD)?;
            nodes.insert(
                *id,
                Node {
                    root,
                    store,
                    route: Route::default(),
                    claimed: None,
                    held: BTreeMap::new(),
                },
            );
        }

        let leader = match fencing {
            Fencing::Shard => Route {
                generation: 1,
                owner: Some(ids[0]),
                replicas: ids[..3].to_vec(),
                previous: Vec::new(),
                seats: BTreeMap::new(),
            },
            Fencing::Key => Route {
                generation: 1,
                owner: None,
                replicas: ids[..3].to_vec(),
                previous: Vec::new(),
                seats: KEYS
                    .iter()
                    .enumerate()
                    .map(|(index, key)| (*key, (ids[index + 1], 1)))
                    .collect(),
            },
        };
        let mut world = Self {
            _directory: directory,
            class,
            fencing,
            rng: Rng::new(seed),
            lossy: true,
            ids,
            nodes,
            leader,
            network: Vec::new(),
            local: VecDeque::new(),
            jobs: Vec::new(),
            acknowledged: BTreeMap::new(),
            claimed: 0,
            claimed_keys: BTreeMap::new(),
            last_claim: 0,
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
        let seat = self.seat(from, &request)?;
        if from == to {
            let reply = self.serve(from, to, &request, seat.as_ref())?;
            self.local.push_back((job, to, reply));
        } else {
            self.network.push(Envelope {
                from,
                to,
                job,
                body: Body::Request(request, seat),
            });
        }
        Ok(())
    }

    // The seat that worker `from` holds, by its own routes, of the key that
    // `request` is about.
    fn seat(&mut self, from: NodeId, request: &Request) -> Result<Option<KeySeat>> {
        let class = self.class;
        let object = request.object();
        let seats = &self.node(from)?.route.seats;
        Ok(seats
            .iter()
            .filter(|(_, (node, _))| *node == from)
            .find(|(key, _)| object == Some(object_name(key)))
            .map(|(key, (_, generation))| KeySeat {
                class,
                project: ProjectId::DEFAULT,
                key: (*key).to_owned(),
                generation: *generation,
            }))
    }

    // Worker `id` claims, commits, and copies a key whose sandbox runs
    // elsewhere, past every generation of it.
    fn intrude(&mut self, id: NodeId) -> Result {
        let key = KEYS[self.rng.index(KEYS.len())];
        let to = self.ids[self.rng.index(self.ids.len())];
        let class = self.class;
        let generation = self.node(to)?.route.generation;
        let version = Version {
            generation: u64::MAX,
            claim: 0,
            sequence: 1,
        };
        let commit = Commit {
            class,
            shard: SHARD,
            generation: version.generation,
            key: key.to_owned(),
            sequence: version.sequence,
            page_size: PAGE_SIZE,
            size_pages: 1,
            pages: vec![page(version)],
            alarm_at: None,
        };
        let requests = [
            Request::Claim {
                class,
                shard: SHARD,
                generation,
                object: Some(ObjectClaim {
                    key: key.to_owned(),
                    writer: version.writer(),
                }),
            },
            Request::Apply {
                generation,
                claim: version.claim,
                base: None,
                commit: Arc::new(commit),
            },
            Request::Install {
                class,
                shard: SHARD,
                generation,
                name: object_name(key),
                writer: Some(version.writer()),
                copy: Arc::new(ObjectFile {
                    data: page(version).data,
                    version,
                    page_size: PAGE_SIZE,
                    key: key.to_owned(),
                    alarm_at: None,
                }),
            },
        ];
        for request in requests {
            // What it may show is at most the key's seat at its own generation.
            let seat = self.seat(id, &request)?;
            if self.serve(id, to, &request, seat.as_ref())?.is_some() {
                return Err(format!("worker {id} wrote {key} without its seat").into());
            }
        }
        self.stats.intrusions += 1;
        Ok(())
    }

    fn serve(
        &mut self,
        from: NodeId,
        to: NodeId,
        request: &Request,
        seat: Option<&KeySeat>,
    ) -> Result<Option<Reply>> {
        let fencing = self.fencing;
        let node = self.node(to)?;
        let routed = Routed {
            project: ProjectId::DEFAULT,
            generation: node.route.generation,
            keeper: node.route.keeper(fencing),
            fencing,
            copying: !node.route.previous.is_empty(),
        };
        let kept = node.route.replicas.contains(&to) || node.route.previous.contains(&to);
        if !kept {
            return Ok(None);
        }
        Ok(serve(&mut node.store, routed, from, request, seat, LIMIT).ok())
    }

    fn deliver(&mut self, index: usize, lose: bool) -> Result {
        let envelope = self.network.swap_remove(index);
        match envelope.body {
            Body::Request(request, seat) => {
                let reply = if lose {
                    None
                } else {
                    self.serve(envelope.from, envelope.to, &request, seat.as_ref())?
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
                let outcome = round.receive(from, reply.as_ref());
                self.commit_step(job, node, key, version, late, outcome)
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
        outcome: Option<Outcome>,
    ) -> Result {
        if let Some(outcome) = outcome {
            if let Job::Commit { done, .. } = &mut self.jobs[job] {
                *done = true;
            }
            let held = self.node(node)?.held.get_mut(key);
            if outcome == Outcome::Durable {
                if late {
                    return Err(format!(
                        "commit {version:?} of {key} was acknowledged although a newer claim had finished before it started"
                    )
                    .into());
                }
                if let Some(held) = held
                    && held.writer == version.writer()
                {
                    held.version = Some(version);
                }
                self.stats.acknowledged += 1;
                self.acknowledged.entry(key).or_default().push(version);
            } else {
                self.node(node)?.held.remove(key);
                self.stats.unacknowledged += 1;
            }
        }

        while let Job::Commit { round, .. } = &mut self.jobs[job]
            && let Some(CopyStep { source, target }) = round.next_copy()
        {
            self.stats.copies += 1;
            let generation = self.node(node)?.route.generation;
            let Some(copy) = self.node(source)?.store.export(&object_name(key))? else {
                self.local.push_back((job, target, None));
                continue;
            };
            self.send(
                node,
                target,
                job,
                Request::Install {
                    class: self.class,
                    shard: SHARD,
                    generation,
                    name: object_name(key),
                    writer: Some(version.writer()),
                    copy: Arc::new(copy),
                },
            )?;
        }
        Ok(())
    }

    fn claim_step(&mut self, job: usize, from: NodeId, reply: Option<Reply>) -> Result {
        // A claim of a key's object may go on before the last replica
        // answers, as `Shards::ask` does.
        let early = self.lossy && self.rng.chance(50);
        let Job::Claim {
            node,
            local,
            object,
            route,
            round,
            phase,
            transfers,
            done,
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        let (node, local, route) = (*node, *local, route.clone());
        // The answer of a replica that the claim went on without; the claim
        // fetches from and copies to only those that had answered.
        if !matches!(**phase, Phase::Asking) && round.pending.contains(&from) {
            round.receive(from, Err(unreached()));
            return Ok(());
        }

        match &mut **phase {
            Phase::Asking => {
                round.receive(from, reply.ok_or_else(unreached));
                let decided = early && object.is_some() && round.is_decided();
                if !round.pending.is_empty() && !decided {
                    return Ok(());
                }
                if let Ok(plan) = round.plan() {
                    *transfers = plan.into();
                    self.next_transfer(job)
                } else {
                    *done = true;
                    Ok(())
                }
            }
            Phase::Fetching(transfer) => {
                let transfer = transfer.clone();
                match reply {
                    Some(Reply::Fetched {
                        copy: Some(mut copy),
                    }) if copy.version == transfer.version => {
                        copy.version = transfer.stamped;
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
                    .durable(local, round.replicas(), &copying.copied)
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
        let mut writer = None;
        if let Job::Claim { phase, object, .. } = &mut self.jobs[job] {
            writer = object.map(|(_, writer)| writer);
            **phase = Phase::Copying(Copying {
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
                    writer,
                    copy: Arc::clone(&copy),
                },
            )?;
        }
        Ok(())
    }

    fn next_transfer(&mut self, job: usize) -> Result {
        let Job::Claim {
            node,
            local,
            route,
            transfers,
            phase,
            ..
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        let (node, local, route) = (*node, *local, route.clone());
        let Some(transfer) = transfers.pop_front() else {
            return self.claimed(job);
        };

        if Some(transfer.source) == local {
            let copy = self.node(node)?.store.export(&transfer.name)?;
            return match copy {
                Some(mut copy) if copy.version == transfer.version => {
                    copy.version = transfer.stamped;
                    self.copy(job, node, &route, transfer, Arc::new(copy))
                }
                _ => {
                    self.fail(job);
                    Ok(())
                }
            };
        }

        **phase = Phase::Fetching(transfer.clone());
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
    // must be in the claimant's files, or for a key's sandbox in the newest
    // version a majority now holds.
    fn claimed(&mut self, job: usize) -> Result {
        let Job::Claim {
            node,
            object,
            route,
            round,
            done,
            ..
        } = &mut self.jobs[job]
        else {
            return Ok(());
        };
        *done = true;
        let (node, object, route) = (*node, *object, route.clone());
        if let Some((key, writer)) = object {
            let generation = writer.generation;
            let newest = round.newest(&object_name(key)).map(|(version, _)| version);
            let stamped = newest.map(|version| round.stamp(version));
            self.stats.claims += 1;
            let claimed = self.claimed_keys.entry(key).or_default();
            *claimed = (*claimed).max(generation);
            self.check_key(key, writer, newest)?;
            let worker = self.node(node)?;
            if worker.route.generation == route.generation
                && worker.route.seats.get(key) == Some(&(node, generation))
            {
                worker.held.insert(
                    key,
                    Held {
                        writer,
                        shard_generation: route.generation,
                        version: stamped,
                    },
                );
            }
            return Ok(());
        }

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
                    // The index names the alarm of the commit held, which a
                    // claim's stamp leaves as its writer set it.
                    let indexed = alarms
                        .iter()
                        .find(|alarm| alarm.key == key)
                        .map(|alarm| alarm.due_at);
                    let writer = history(&copy.data)
                        .get(&copy.version.sequence)
                        .copied()
                        .unwrap_or_default();
                    let written = Version {
                        generation: writer.generation,
                        claim: writer.claim,
                        sequence: copy.version.sequence,
                    };
                    if indexed != Some(alarm_of(written)) {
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
                if held.get(&version.sequence) != Some(&version.writer()) {
                    return Err(format!(
                        "the claim at generation {before} lost commit {version:?} of {key}: {held:?}"
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    // The newest version of `key` that the claim of a sandbox found holds
    // every commit of an older writer that was acknowledged.
    fn check_key(&mut self, key: &'static str, writer: Writer, newest: Option<Version>) -> Result {
        let mut held = BTreeMap::new();
        if let Some(version) = newest {
            for id in self.ids.clone() {
                let copy = self.node(id)?.store.export(&object_name(key))?;
                if let Some(copy) = copy
                    && copy.version >= version
                {
                    held = history(&copy.data);
                    break;
                }
            }
        }
        for version in self
            .acknowledged
            .get(key)
            .into_iter()
            .flatten()
            .filter(|version| version.writer() < writer)
        {
            if held.get(&version.sequence) != Some(&version.writer()) {
                return Err(format!(
                    "the claim of {key} by {writer:?} lost commit {version:?}: {held:?}"
                )
                .into());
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
        node.held.retain(|key, held| {
            route.seats.get(key) == Some(&(id, held.writer.generation))
                && route.generation == held.shard_generation
        });
        // A worker that keeps no replica of the shard deletes it.
        if !route.replicas.contains(&id) && !route.previous.contains(&id) {
            remove_others(&node.root, |_, _| false)?;
            node.store = ShardStore::open(&node.root, class, SHARD)?;
        }
        node.route = route;
        Ok(())
    }

    // The leader gives the shard a new generation and owner, and sometimes
    // other replicas; with key fencing, other replicas only, the first of
    // which copies the shard to the others.
    fn move_shard(&mut self) -> Result {
        self.stats.moves += 1;
        let owner = self.ids[self.rng.index(self.ids.len())];
        let old = self.leader.replicas.clone();
        let mut replicas = vec![owner];
        if self.rng.chance(60) {
            replicas.extend(old.iter().filter(|node| **node != owner));
        }
        while replicas.len() < 3 {
            let other = self.ids[self.rng.index(self.ids.len())];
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
        if self.fencing == Fencing::Shard {
            self.leader.owner = Some(owner);
        }
        self.leader.replicas = replicas;
        self.update_route(owner)
    }

    // The leader starts a key's sandbox on another worker, at the key's next
    // generation.
    fn move_key(&mut self) -> Result {
        let key = KEYS[self.rng.index(KEYS.len())];
        let node = self.ids[self.rng.index(self.ids.len())];
        let generation = self.leader.seats.get(key).map_or(0, |(_, g)| *g) + 1;
        self.leader.seats.insert(key, (node, generation));
        self.stats.moves += 1;
        self.update_route(node)?;
        // A new sandbox's agent loads its storage as it starts.
        self.start_key_claim(node, key)
    }

    fn start_claim(&mut self, id: NodeId) -> Result {
        let route = self.node(id)?.route.clone();
        let running = self
            .jobs
            .iter()
            .any(|job| matches!(job, Job::Claim { node, done: false, .. } if *node == id));
        let keeps = route.keeper(self.fencing) == Some(id)
            && (self.fencing == Fencing::Shard || !route.previous.is_empty());
        if running || !keeps || self.node(id)?.claimed == Some(route.generation) {
            return Ok(());
        }
        let writer = match self.fencing {
            Fencing::Shard => Writer {
                generation: route.generation,
                claim: 0,
            },
            Fencing::Key => Writer::default(),
        };
        let round = ClaimRound::new(Some(id), writer, 0, &route.replicas, &route.previous);
        self.start_round(id, Some(id), None, route, round)
    }

    // A sandbox's worker claims the object of a key it runs, once its shard
    // is copied to its replicas.
    fn start_key_claim(&mut self, id: NodeId, key: &'static str) -> Result {
        let route = self.node(id)?.route.clone();
        let running = self
            .jobs
            .iter()
            .any(|job| matches!(job, Job::Claim { node, done: false, .. } if *node == id));
        let Some((seat, generation)) = route.seats.get(key).copied() else {
            return Ok(());
        };
        let current = self.node(id)?.held.get(key).is_some_and(|held| {
            held.writer.generation == generation && held.shard_generation == route.generation
        });
        if running || seat != id || current || !route.previous.is_empty() {
            return Ok(());
        }
        self.last_claim += 1;
        let writer = Writer {
            generation,
            claim: self.last_claim,
        };
        let round = ClaimRound::new(None, writer, 0, &route.replicas, &[]);
        self.start_round(id, None, Some((key, writer)), route, round)
    }

    fn start_round(
        &mut self,
        id: NodeId,
        local: Option<NodeId>,
        object: Option<(&'static str, Writer)>,
        route: Route,
        round: ClaimRound,
    ) -> Result {
        let targets = round.targets();
        let job = self.jobs.len();
        let generation = route.generation;
        self.jobs.push(Job::Claim {
            node: id,
            local,
            object,
            route,
            round,
            phase: Box::new(Phase::Asking),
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
                    generation,
                    object: object.map(|(key, writer)| ObjectClaim {
                        key: key.to_owned(),
                        writer,
                    }),
                },
            )?;
        }
        self.pump()
    }

    // A commit from a worker that believes it owns the shard, as
    // `Shards::commit` makes it, or with key fencing from a worker that
    // believes it runs the key's sandbox, as `Shards::commit_object` does.
    fn start_commit(&mut self, id: NodeId, key: &'static str) -> Result {
        if self.fencing == Fencing::Key {
            return self.start_key_commit(id, key);
        }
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
        if node.store.claim(route.generation).is_err() {
            return Ok(());
        }
        let base = node.store.version(&object_name(key))?;
        let version = Version {
            generation: route.generation,
            claim: 0,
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
            alarm_at: Some(alarm_of(version)),
        });
        if node
            .store
            .apply(&commit, 0, commit.generation, base, LIMIT)?
            != Applied::Applied
        {
            return Err("an owner's own copy was behind".into());
        }
        let mut round = CommitRound::new(Some(id), &route.replicas);
        let first = round.receive(id, Some(&Reply::Applied));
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
                    generation: version.generation,
                    claim: version.claim,
                    base,
                    commit: Arc::clone(&commit),
                },
            )?;
        }
        self.commit_step(job, id, key, version, late > version.generation, first)?;
        self.pump()
    }

    fn start_key_commit(&mut self, id: NodeId, key: &'static str) -> Result {
        let class = self.class;
        let late = self.claimed_keys.get(key).copied().unwrap_or_default();
        let node = self.node(id)?;
        let route = node.route.clone();
        let Some(held) = node.held.get(key).copied() else {
            return Ok(());
        };
        if route.seats.get(key) != Some(&(id, held.writer.generation))
            || held.shard_generation != route.generation
            || !route.previous.is_empty()
        {
            return Ok(());
        }
        let base = held.version;
        let version = Version {
            generation: held.writer.generation,
            claim: held.writer.claim,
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
            alarm_at: Some(alarm_of(version)),
        });
        let round = CommitRound::new(None, &route.replicas);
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
        for target in targets {
            self.send(
                id,
                target,
                job,
                Request::Apply {
                    generation: route.generation,
                    claim: version.claim,
                    base,
                    commit: Arc::clone(&commit),
                },
            )?;
        }
        self.pump()
    }

    fn committing(&self, id: NodeId, key: &str) -> bool {
        self.jobs.iter().any(|job| {
            matches!(job, Job::Commit { node, key: k, done: false, .. } if *node == id && *k == key)
        })
    }

    fn step(&mut self) -> Result {
        let roll = self.rng.below(100);
        let id = self.ids[self.rng.index(self.ids.len())];
        match roll {
            0..=56 if !self.network.is_empty() => {
                let index = self.rng.index(self.network.len());
                self.deliver(index, false)
            }
            57..=61 if !self.network.is_empty() => {
                let index = self.rng.index(self.network.len());
                self.deliver(index, true)
            }
            0..=79 => {
                let key = KEYS[self.rng.index(KEYS.len())];
                if self.committing(id, key) {
                    return Ok(());
                }
                self.start_commit(id, key)
            }
            80..=82 => self.start_claim(id),
            85 if self.fencing == Fencing::Key && self.rng.chance(50) => self.intrude(id),
            83..=85 => {
                let key = KEYS[self.rng.index(KEYS.len())];
                self.start_key_claim(id, key)
            }
            86 if self.fencing == Fencing::Key && self.rng.chance(50) => self.move_key(),
            86 => self.move_shard(),
            87..=98 => self.update_route(id),
            _ => {
                // A restart forgets what the worker claimed, and keeps its
                // files.
                let class = self.class;
                let node = self.node(id)?;
                node.store = ShardStore::open(&node.root, class, SHARD)?;
                node.claimed = None;
                node.held.clear();
                Ok(())
            }
        }
    }

    // Loses the requests on their way to `nodes`.
    fn lose_requests(&mut self, nodes: &[NodeId]) -> Result {
        while let Some(index) = self.network.iter().position(|envelope| {
            nodes.contains(&envelope.to) && matches!(envelope.body, Body::Request(..))
        }) {
            self.deliver(index, true)?;
        }
        Ok(())
    }

    // Delivers everything still on its way, without losses.
    fn drain(&mut self) -> Result {
        let lossy = mem::replace(&mut self.lossy, false);
        while !self.network.is_empty() {
            let index = self.rng.index(self.network.len());
            self.deliver(index, false)?;
        }
        self.lossy = lossy;
        Ok(())
    }

    // With every route current and no losses, the owner claims, commits to
    // every key, and the replicas end equal.
    fn heal(&mut self) -> Result {
        if self.fencing == Fencing::Key {
            return self.heal_keys();
        }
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

impl World {
    // With every route current and no losses, the keeper copies the shard to
    // its replicas, each key's sandbox claims its object and commits, and the
    // replicas end equal.
    fn heal_keys(&mut self) -> Result {
        self.drain()?;
        for _ in 0..4 {
            for id in self.ids.clone() {
                self.update_route(id)?;
            }
            if self.leader.previous.is_empty() {
                break;
            }
            let keeper = self.leader.replicas[0];
            self.start_claim(keeper)?;
            self.drain()?;
        }
        if !self.leader.previous.is_empty() {
            return Err("the keeper could not copy the shard with every worker up".into());
        }
        for id in self.ids.clone() {
            self.update_route(id)?;
        }

        for key in KEYS {
            let (node, generation) = self.leader.seats[key];
            self.start_key_claim(node, key)?;
            self.drain()?;
            if self
                .node(node)?
                .held
                .get(key)
                .map(|held| held.writer.generation)
                != Some(generation)
            {
                return Err(format!("the sandbox of {key} could not claim it").into());
            }
            let before = self.stats.acknowledged;
            self.start_commit(node, key)?;
            self.drain()?;
            let full = self.node(node)?.held[key]
                .version
                .is_some_and(|version| version.sequence >= MAX_SEQUENCE);
            if self.stats.acknowledged == before && !full {
                return Err(format!("a commit to {key} failed with every worker up").into());
            }
            let mut newest = None;
            for id in self.leader.replicas.clone() {
                let copy = self.node(id)?.store.export(&object_name(key))?;
                newest = newest.max(copy.map(|copy| copy.version));
            }
            let last = Writer {
                generation: u64::MAX,
                claim: u64::MAX,
            };
            self.check_key(key, last, newest)?;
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
        Ok(())
    }
}

fn run(seed: u64, fencing: Fencing) -> Result<Stats, String> {
    let mut world =
        World::create(seed, fencing).map_err(|error| format!("seed {seed}: {error}"))?;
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

// Each seed is its own world; they run side by side, since most of the time
// goes to syncing files.
fn run_all(fencing: Fencing) -> Result<Stats, String> {
    let results: Vec<Result<Stats, String>> = thread::scope(|scope| {
        #[expect(
            clippy::needless_collect,
            reason = "every seed starts before any is joined, so they run side by side"
        )]
        let runs: Vec<_> = (1..=SEEDS)
            .map(|seed| scope.spawn(move || run(seed, fencing)))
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
        totals.intrusions += stats.intrusions;
    }
    Ok(totals)
}

#[test]
fn test_no_acknowledged_commit_is_lost_across_owner_changes_losses_and_restarts() -> Result {
    let totals = run_all(Fencing::Shard)?;

    // The schedules reach the cases the test is for. Every claim copies its
    // stamped versions, which leaves fewer steps for commits.
    assert!(totals.acknowledged > 1500, "{totals:?}");
    assert!(totals.unacknowledged > 200, "{totals:?}");
    assert!(totals.copies > 200, "{totals:?}");
    assert!(totals.claims > 300, "{totals:?}");
    assert!(totals.moves > 800, "{totals:?}");
    Ok(())
}

#[test]
fn test_no_acknowledged_commit_of_a_key_is_lost_across_sandbox_moves_and_replica_changes() -> Result
{
    let totals = run_all(Fencing::Key)?;

    // The schedules reach the cases the test is for.
    assert!(totals.acknowledged > 1000, "{totals:?}");
    assert!(totals.unacknowledged > 100, "{totals:?}");
    assert!(totals.copies > 100, "{totals:?}");
    assert!(totals.claims > 300, "{totals:?}");
    assert!(totals.moves > 800, "{totals:?}");
    assert!(totals.intrusions > 200, "{totals:?}");
    Ok(())
}

fn writer(generation: u64, claim: u64) -> Writer {
    Writer { generation, claim }
}

// One key, written by hand: a sandbox's commit reaches only C, and the
// sandbox claims again without C and writes another commit in its place. C
// must not count the failed one as the other, or a later claim could take it.
#[test]
fn test_a_commit_in_the_place_of_a_failed_one_is_another_version() -> Result {
    let mut world = World::create(13, Fencing::Key)?;
    world.lossy = false;
    let [a, b, c, d] = [world.ids[0], world.ids[1], world.ids[2], world.ids[3]];
    world.leader.seats.insert("alpha", (d, 1));
    for id in world.ids.clone() {
        world.update_route(id)?;
    }

    world.start_key_claim(d, "alpha")?;
    world.drain()?;
    world.start_commit(d, "alpha")?;
    world.drain()?;
    world.start_commit(d, "alpha")?;
    world.lose_requests(&[a, b])?;
    world.drain()?;
    assert_eq!(world.stats.unacknowledged, 1);

    world.start_key_claim(d, "alpha")?;
    world.lose_requests(&[c])?;
    world.drain()?;
    world.start_commit(d, "alpha")?;
    world.drain()?;
    let first = Version {
        generation: 1,
        claim: 1,
        sequence: 1,
    };
    let second = Version {
        claim: 2,
        sequence: 2,
        ..first
    };
    assert_eq!(world.acknowledged["alpha"], vec![first, second]);

    let expected = BTreeMap::from([(1, first.writer()), (2, second.writer())]);
    for id in [a, b, c] {
        let copy = world.node(id)?.store.export(&object_name("alpha"))?;
        let copy = copy.ok_or("a replica holds nothing")?;
        assert_eq!(copy.version, second);
        assert_eq!(history(&copy.data), expected);
    }
    Ok(())
}

// One key, written by hand: B is behind when the third commit of the old
// sandbox reaches it, and the whole copy it gets instead arrives after the
// new sandbox claimed the key at B and C, without that commit. The copy must
// not count, or the commit would be acknowledged and lost.
#[test]
fn test_a_copy_for_an_old_sandboxs_commit_is_fenced_by_the_new_one() -> Result {
    let mut world = World::create(17, Fencing::Key)?;
    world.lossy = false;
    let [a, b, c, d] = [world.ids[0], world.ids[1], world.ids[2], world.ids[3]];
    world.leader.seats.insert("alpha", (d, 1));
    for id in world.ids.clone() {
        world.update_route(id)?;
    }

    world.start_key_claim(d, "alpha")?;
    world.drain()?;
    world.start_commit(d, "alpha")?;
    world.drain()?;
    world.start_commit(d, "alpha")?;
    world.lose_requests(&[b])?;
    world.drain()?;
    assert_eq!(world.acknowledged["alpha"].len(), 2);

    // A takes the third before B answers that it is behind.
    world.start_commit(d, "alpha")?;
    world.lose_requests(&[c])?;
    for (from, to) in [(d, a), (a, d), (d, b), (b, d)] {
        let index = world
            .network
            .iter()
            .position(|envelope| envelope.from == from && envelope.to == to)
            .ok_or("a message is missing")?;
        world.deliver(index, false)?;
    }
    let copy = world
        .network
        .iter()
        .position(|envelope| matches!(envelope.body, Body::Request(Request::Install { .. }, _)))
        .ok_or("no copy went to the replica that is behind")?;
    let copy = world.network.swap_remove(copy);
    assert_eq!(copy.to, b);

    world.leader.seats.insert("alpha", (c, 2));
    world.update_route(c)?;
    world.start_key_claim(c, "alpha")?;
    world.lose_requests(&[a])?;
    world.drain()?;
    assert_eq!(world.claimed_keys["alpha"], 2);

    world.network.push(copy);
    world.drain()?;
    assert_eq!(world.acknowledged["alpha"].len(), 2);
    assert_eq!(world.stats.unacknowledged, 1);
    Ok(())
}

// One key, written by hand: a sandbox's commits after a newer sandbox of
// the key claimed it are refused, from any worker, and the newer one goes on
// from the last acknowledged commit.
#[test]
fn test_an_old_sandbox_of_a_key_is_fenced_by_the_new_one() -> Result {
    let mut world = World::create(11, Fencing::Key)?;
    world.lossy = false;
    let [a, _, c, d] = [world.ids[0], world.ids[1], world.ids[2], world.ids[3]];
    world.leader.seats.insert("alpha", (d, 1));
    for id in world.ids.clone() {
        world.update_route(id)?;
    }

    // D keeps no replica, and commits to A, B, and C.
    world.start_key_claim(d, "alpha")?;
    world.drain()?;
    for _ in 0..2 {
        world.start_commit(d, "alpha")?;
        world.drain()?;
    }
    assert_eq!(world.acknowledged["alpha"].len(), 2);

    // The key's sandbox moves to C at generation 2; D's routes still say D.
    world.leader.seats.insert("alpha", (c, 2));
    world.update_route(c)?;
    world.start_key_claim(c, "alpha")?;
    // A misses the claim, so B and C are its majority.
    let to_a: Vec<usize> = (0..world.network.len())
        .filter(|index| world.network[*index].to == a)
        .collect();
    for index in to_a.into_iter().rev() {
        world.deliver(index, true)?;
    }
    world.drain()?;
    assert_eq!(world.claimed_keys["alpha"], 2);

    // D's next commit reaches A only.
    let before = world.stats.acknowledged;
    world.start_commit(d, "alpha")?;
    world.drain()?;
    assert_eq!(world.stats.acknowledged, before);
    assert_eq!(world.stats.unacknowledged, 1);

    // C's commit follows D's second, not its refused third.
    world.start_commit(c, "alpha")?;
    world.drain()?;
    let held = history(
        &world
            .node(c)?
            .store
            .export(&object_name("alpha"))?
            .ok_or("c holds nothing")?
            .data,
    );
    let (old, new) = (writer(1, 1), writer(2, 2));
    assert_eq!(held, BTreeMap::from([(1, old), (2, old), (3, new)]));
    Ok(())
}

// One replica set, written by hand: the old owner's commits after the new
// owner's claim are refused, and a replica that missed commits catches up.
#[test]
fn test_an_old_owner_is_fenced_and_a_behind_replica_catches_up() -> Result {
    let mut world = World::create(7, Fencing::Shard)?;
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
    let (old, new) = (writer(1, 0), writer(2, 0));
    assert_eq!(
        held,
        BTreeMap::from([(1, old), (2, old), (3, old), (4, new)])
    );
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
            claim: 0,
            sequence: 1,
        })],
        alarm_at: Some(UnixMillis::from_ms(1_700_000_000_000)),
    });
    let copy = Arc::new(ObjectFile {
        version: Version {
            generation: 3,
            claim: 9,
            sequence: 4,
        },
        page_size: PAGE_SIZE,
        key: "k".to_owned(),
        alarm_at: Some(UnixMillis::from_ms(1_700_000_000_000)),
        data: vec![5; 1024],
    });
    for request in [
        Request::Claim {
            class,
            shard: 2,
            generation: 3,
            object: None,
        },
        Request::Claim {
            class,
            shard: 2,
            generation: 3,
            object: Some(ObjectClaim {
                key: "k".to_owned(),
                writer: writer(5, 9),
            }),
        },
        Request::Apply {
            generation: 3,
            claim: 9,
            base: None,
            commit,
        },
        Request::Install {
            class,
            shard: 2,
            generation: 3,
            name: object_name("k"),
            writer: Some(writer(5, 9)),
            copy: Arc::clone(&copy),
        },
        Request::Fetch {
            class,
            shard: 2,
            generation: 3,
            name: object_name("k"),
        },
    ] {
        let message = Message {
            request,
            voucher: None,
        };
        assert_eq!(Message::decode(&message.encode()?)?, message);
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

// A schedule that loses a served version without the stamp: generation 1
// leaves version (1, 1) on A alone, generation 2 leaves (2, 1) on B alone,
// generation 3 claims A and C and serves (1, 1), and generation 4 claims B
// and C.
#[test]
fn test_a_claim_stamps_what_it_serves_so_an_older_fork_loses_to_it() -> Result {
    let [a, b, c] = [node_id(0), node_id(1), node_id(2)];
    let replicas = [a, b, c];
    let name = object_name("alpha");
    let claimed = |objects: &[(&str, Version)]| Reply::Claimed {
        objects: objects
            .iter()
            .map(|(name, version)| ((*name).to_owned(), *version))
            .collect(),
    };
    let version = |generation, sequence| Version {
        generation,
        claim: 0,
        sequence,
    };

    let mut third = ClaimRound::new(Some(a), writer(3, 0), 0, &replicas, &[]);
    third.receive(a, Ok(claimed(&[(&name, version(1, 1))])));
    third.receive(b, Err(unreached()));
    third.receive(c, Ok(claimed(&[])));
    let plan = third.plan()?;
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].version, version(1, 1));
    assert_eq!(plan[0].stamped, version(3, 1));
    assert_eq!(plan[0].targets, vec![a, c]);

    let mut fourth = ClaimRound::new(Some(b), writer(4, 0), 0, &replicas, &[]);
    fourth.receive(a, Err(unreached()));
    fourth.receive(b, Ok(claimed(&[(&name, version(2, 1))])));
    fourth.receive(c, Ok(claimed(&[(&name, version(3, 1))])));
    let plan = fourth.plan()?;
    assert_eq!(plan[0].version, version(3, 1));
    assert_eq!(plan[0].source, c);
    assert_eq!(plan[0].stamped, version(4, 1));
    Ok(())
}
