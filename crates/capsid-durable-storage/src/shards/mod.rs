use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{
    ErrorReport as _,
    diagnostic::{Level, RepeatedBy},
    len_u64, millis,
    sync::lock,
    units::MIB,
};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, poll_until_async};
use capsid_identity::Voucher;
use capsid_model::{
    AttemptId, DurableClassId, InstanceId, NodeId, ProjectId,
    durable::{OWNER_LEASE_MS, ObjectCall, Settled, ShardReport, StoredState, shard_of},
    private_network::{DurableRoute, Endpoint, Fencing, Routes, Seat},
    time::UnixMillis,
};
use capsid_protocol::durable::{Acknowledged, Commit, SandboxSeat, StoredAlarm};
use capsid_quorum::{CLAIM_GRACE, Peers, REQUEST_TIMEOUT, Slots};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
    task,
};

use crate::{
    KeyName, ShardKey,
    keys::Keys,
    replica::{
        self, ClaimRound, CommitRound, CopyStep, Message, ObjectClaim, Outcome, Reply, Request,
        Routed, Transfer,
    },
    seat::KeySeat,
    shard::{
        Applied, Object, ObjectFile, ShardStore, Stored, Version, Writer, object_name,
        remove_others,
    },
};

const OWNER_LEASE_TTL: Duration = Duration::from_millis(OWNER_LEASE_MS);

// The number of an owner's claims, as `Writer` says.
const OWNER_CLAIM: u64 = 0;

// How long a replica may take to send or take a whole object.
const COPY_TIMEOUT: Duration = Duration::from_mins(2);

// How long a new owner waits for the leader to record that it copied a shard
// to new replicas, and how often it looks.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

const SETTLE_INTERVAL: Duration = Duration::from_millis(100);

// The attempt that commits to or reads from a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Caller {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub project: ProjectId,
}

#[derive(Default)]
struct Table {
    routes: BTreeMap<ShardKey, DurableRoute>,

    seats: BTreeMap<InstanceId, Seat>,

    // The seats here that keep storage, by the names of their objects.
    passes: BTreeMap<(DurableClassId, String), Pass>,
}

// A seat of this worker, with what proves it to the replicas.
#[derive(Clone)]
struct Pass {
    seat: KeySeat,

    voucher: Voucher,
}

impl Table {
    // The route of a shard that worker `node` keeps a replica of.
    fn kept(&self, node: NodeId, key: ShardKey) -> Option<&DurableRoute> {
        self.routes.get(&key).filter(|route| keeps(node, route))
    }
}

fn keeps(node: NodeId, route: &DurableRoute) -> bool {
    !route.call_only && (route.replicas.contains(&node) || route.previous.contains(&node))
}

struct Inner {
    root: StateRoot,

    // This worker, as its routes name it; unknown until the first routes.
    node: Mutex<Option<NodeId>>,

    peers: Arc<dyn Peers<Message, Reply>>,

    // Locked before `slots` wherever both are.
    table: Mutex<Table>,

    // When the worker last heard from its controller: the start of the last
    // heartbeat that it answered.
    contact: Mutex<Option<Instant>>,

    slots: Slots<ShardKey, ShardStore>,

    // Why the size of a shard could not be read for the last report.
    unread: Mutex<RepeatedBy<ShardKey>>,

    // The generation at which this worker claimed each shard it owns.
    claimed: Mutex<BTreeMap<ShardKey, u64>>,

    // One claim at a time for each shard.
    claiming: Mutex<BTreeMap<ShardKey, Arc<AsyncMutex<()>>>>,

    // What this worker knows of the object of each key whose sandbox runs
    // here, since its last claim of it.
    objects: Mutex<BTreeMap<KeyName, Held>>,

    // The number of the last claim of a key's object.
    last_claim: Mutex<u64>,

    keys: Keys,
}

// A key-fenced object that this worker claimed for the key's sandbox: as
// which writer, at which generation of the shard, and the version its next
// commit follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Held {
    writer: Writer,

    shard_generation: u64,

    version: Option<Version>,

    // What its database holds as of `version`.
    bytes: u64,
}

// An object's database as a key's sandbox opens it: the newest version, and
// the sequence its next commit follows. The file is none when the object
// holds nothing of the key's current life, after `capsid durable rm`.
#[derive(Debug)]
pub struct Loaded {
    pub file: Option<ObjectFile>,

    pub sequence: u64,
}

// The durable shards a worker keeps: the routes its controller sent, its
// lease, each shard's files, and the replicas of the shards its hosts own.
#[derive(Clone)]
pub struct Shards(Arc<Inner>);

impl Shards {
    pub fn new(root: StateRoot, peers: Arc<dyn Peers<Message, Reply>>) -> Self {
        Self(Arc::new(Inner {
            root,
            node: Mutex::default(),
            peers,
            table: Mutex::default(),
            contact: Mutex::default(),
            slots: Slots::default(),
            unread: Mutex::new(RepeatedBy::at(Level::Warning)),
            claimed: Mutex::default(),
            claiming: Mutex::default(),
            objects: Mutex::default(),
            last_claim: Mutex::default(),
            keys: Keys::default(),
        }))
    }

    // The requests, turns, and alarms of the sandboxes that run here.
    pub fn keys(&self) -> &Keys {
        &self.0.keys
    }

    // Takes the durable routes of worker `node`'s table, with the vouchers for
    // its seats, and deletes the storage of the shards it no longer keeps,
    // those of removed classes among them.
    pub fn route(
        &self,
        node: NodeId,
        routes: &Routes,
        vouchers: &BTreeMap<InstanceId, Voucher>,
    ) -> Result<()> {
        *lock(&self.0.node) = Some(node);
        let kept: BTreeSet<ShardKey> = {
            let mut table = lock(&self.0.table);
            table.routes = routes
                .durables
                .iter()
                .map(|route| ((route.class, route.shard), route.clone()))
                .collect();
            table.seats = routes
                .seats
                .iter()
                .map(|seat| (seat.instance, seat.clone()))
                .collect();
            table.passes = routes
                .seats
                .iter()
                .filter_map(|seat| {
                    let pass = Pass {
                        seat: KeySeat::of(seat),
                        voucher: vouchers.get(&seat.instance)?.clone(),
                    };
                    Some(((seat.class, object_name(&seat.key)), pass))
                })
                .collect();
            lock(&self.0.objects).retain(|(class, key), held| {
                table.seats.values().any(|seat| {
                    seat.class == *class
                        && seat.key == *key
                        && seat.generation == held.writer.generation
                })
            });
            let kept: BTreeSet<ShardKey> = table
                .routes
                .iter()
                .filter(|(_, route)| keeps(node, route))
                .map(|(key, _)| *key)
                .collect();
            // A request in progress finishes before its shard's store closes.
            self.0.slots.keep(|key| kept.contains(key));
            lock(&self.0.unread).retain(|key| kept.contains(key));

            lock(&self.0.claimed).retain(|key, generation| {
                table.routes.get(key).is_some_and(|route| {
                    route.generation == *generation && route.keeper() == Some(node)
                })
            });
            kept
        };

        if routes.keep_unnamed {
            return Ok(());
        }
        remove_others(&self.0.root, |class, shard| kept.contains(&(class, shard)))
    }

    pub fn contacted(&self, at: Instant) {
        let mut contact = lock(&self.0.contact);
        if contact.is_none_or(|last| last < at) {
            *contact = Some(at);
        }
    }

    // Refuses while the worker has been out of touch with its controller
    // for the lease, after which the controller may move its shards.
    fn lease(&self) -> Result<()> {
        let contact = *lock(&self.0.contact);
        match contact {
            Some(at) if at.elapsed() < OWNER_LEASE_TTL => Ok(()),
            Some(at) => Err(Error::busy(format!(
                "this worker last reached its controller {} ms ago, past its {OWNER_LEASE_MS} ms lease on durable shards",
                millis(at.elapsed())
            ))),
            None => Err(Error::busy(
                "this worker has not reached its controller yet, so it holds no lease on durable shards",
            )),
        }
    }

    // The route of the shard that `caller` owns and `call` names, where the
    // call's key belongs, while the worker's lease holds.
    fn owned(&self, caller: Caller, call: &ObjectCall) -> Result<DurableRoute> {
        let route = self.owned_shard(caller, call.class, call.shard, call.generation)?;
        check_key_shard(&route, &call.key, call.shard)?;
        Ok(route)
    }

    // The route of a shard that `caller` owns at `generation`, while the
    // worker's lease holds.
    fn owned_shard(
        &self,
        caller: Caller,
        class: DurableClassId,
        shard: u16,
        generation: u64,
    ) -> Result<DurableRoute> {
        self.lease()?;
        let route = self.find_route(class, shard)?;
        let node = self.node()?;
        let owns = !route.call_only
            && route.fencing == Fencing::Shard
            && route.owner.is_some_and(|owner| {
                owner.instance == caller.instance
                    && owner.attempt == caller.attempt
                    && owner.node == node
            });
        if route.project != caller.project || !owns {
            return Err(Error::conflict(format!(
                "attempt {} does not own shard {shard} of durable class {class}",
                caller.attempt
            )));
        }

        check_generation(&route, generation)?;
        Ok(route)
    }

    fn find_route(&self, class: DurableClassId, shard: u16) -> Result<DurableRoute> {
        let route = lock(&self.0.table)
            .routes
            .get(&(class, shard))
            .cloned()
            .ok_or_else(|| {
                Error::conflict(format!(
                    "this worker has no route to shard {shard} of durable class {class}"
                ))
            })?;
        check_kept(&route)?;
        Ok(route)
    }

    // The route of the shard that holds `key` of `class`, for a script host
    // of `project` that calls the object.
    pub fn calling(
        &self,
        project: ProjectId,
        class: DurableClassId,
        key: &str,
    ) -> Result<DurableRoute> {
        let table = lock(&self.0.table);
        let unknown = || {
            Error::not_found(format!(
                "this worker has no route to durable class {class} of the caller's project"
            ))
        };
        let shards = table
            .routes
            .range((class, 0)..=(class, u16::MAX))
            .next()
            .map(|(_, route)| route.shards)
            .ok_or_else(unknown)?;
        let route = table
            .routes
            .get(&(class, shard_of(key, shards)))
            .filter(|route| route.project == project)
            .ok_or_else(unknown)?;
        check_kept(route)?;
        Ok(route.clone())
    }

    // Refuses a call to an object here from a worker that nothing binding its
    // class runs on, as far as this worker knows yet.
    pub fn check_caller(&self, from: NodeId, call: &ObjectCall) -> Result<()> {
        let route = self.find_route(call.class, call.shard)?;
        check_client(from, call.class, &route.clients)
    }

    // The owner, on worker `node`, of the shard that a request for `call`
    // names, while it holds the shard at the call's generation and the
    // worker's lease holds.
    pub fn serving(&self, node: NodeId, call: &ObjectCall) -> Result<Endpoint> {
        self.lease()?;
        let route = self.find_route(call.class, call.shard)?;
        let owner = route
            .owner
            .filter(|owner| owner.node == node && !route.call_only)
            .ok_or_else(|| {
                Error::conflict(format!(
                    "shard {} of durable class {} has no owner on this worker",
                    call.shard, call.class
                ))
            })?;
        check_generation(&route, call.generation)?;
        check_key_shard(&route, &call.key, call.shard)?;
        Ok(owner)
    }

    // Applies a commit from the shard's owner to this worker's replica, and
    // answers once a majority of the shard's replicas have it.
    pub async fn commit(&self, caller: Caller, commit: Commit) -> Result<Acknowledged> {
        let route = self.owned_shard(caller, commit.class, commit.shard, commit.generation)?;
        check_key_shard(&route, &commit.key, commit.shard)?;
        self.ready(&route).await?;
        let started = Instant::now();
        let limit = limit_bytes(&route);
        let full = route.storage_full;
        let commit = Arc::new(commit);
        let applied = Arc::clone(&commit);
        let base = self
            .with_claimed(route.clone(), move |store| {
                let name = object_name(&applied.key);
                if full {
                    refuse_growth(&applied, store.object_bytes(&name)?)?;
                }

                let base = store.version(&name)?;
                let last = base.map_or(0, |base| base.sequence);
                if applied.sequence != last + 1 {
                    return Err(Error::conflict(format!(
                        "commit {} of durable {}/{} follows commit {last} here",
                        applied.sequence, applied.class, applied.key
                    )));
                }

                match store.apply(&applied, OWNER_CLAIM, applied.generation, base, limit)? {
                    Applied::Applied => Ok(base),
                    Applied::Behind => Err(Error::conflict(format!(
                        "durable {}/{} changed during its commit",
                        applied.class, applied.key
                    ))),
                }
            })
            .await?;

        let local = self.node()?;
        let mut round = CommitRound::new(Some(local), &route.replicas);
        let first = round.receive(local, Some(&Reply::Applied));
        self.replicate(route, &commit, OWNER_CLAIM, base, round, first)
            .await?;
        self.0
            .keys
            .meters()
            .commit(commit.class, commit.shard, started.elapsed());
        Ok(Acknowledged {
            sequence: commit.sequence,
        })
    }

    // Sends a commit over `base`, made after its writer's claim number
    // `claim`, to the replicas of `round`, and waits until a majority hold
    // it, or it can't be durable; copies to replicas that are behind go on
    // after the answer.
    async fn replicate(
        &self,
        route: DurableRoute,
        commit: &Arc<Commit>,
        claim: u64,
        base: Option<Version>,
        round: CommitRound,
        first: Option<Outcome>,
    ) -> Result<()> {
        let apply = Request::Apply {
            generation: route.generation,
            claim,
            base,
            commit: Arc::clone(commit),
        };
        let targets = round.targets();
        let (sent, replies) = mpsc::unbounded_channel();
        for node in targets {
            self.deliver(node, apply.clone(), REQUEST_TIMEOUT, sent.clone());
        }

        let (outcome, done) = oneshot::channel();
        let follow = Follow {
            shards: self.clone(),
            route,
            key: commit.key.clone(),
            writer: Version::of(commit, claim).writer(),
            round,
            sent,
            replies,
        };
        task::spawn(follow.run(first, outcome));
        let outcome = done
            .await
            .map_err(|error| Error::internal("a commit's replication ended").with_source(error))?;
        outcome.into_result(&format!(
            "commit {} of durable {}/{}",
            commit.sequence, commit.class, commit.key
        ))
    }

    // Reads an object's database for the shard's owner, once its worker
    // claimed the shard's generation.
    pub async fn read(&self, caller: Caller, call: ObjectCall) -> Result<Option<Stored>> {
        let route = self.owned(caller, &call)?;
        self.ready(&route).await?;
        self.with_claimed(route, move |store| store.read(&call.key))
            .await
    }

    // What this worker keeps of an object, for the shard's owner, once its
    // worker claimed the shard's generation.
    pub async fn describe(&self, caller: Caller, call: ObjectCall) -> Result<Option<StoredState>> {
        let route = self.owned(caller, &call)?;
        self.ready(&route).await?;
        self.with_claimed(route, move |store| store.describe(&call.key))
            .await
    }

    // What to tell the leader about durable shards: what was counted since
    // the last report taken, and the sizes of the shards whose storage this
    // worker keeps first.
    pub async fn report(&self) -> Result<Option<ShardReport>> {
        let Ok(node) = self.node() else {
            return Ok(None);
        };

        let kept: Vec<ShardKey> = lock(&self.0.table)
            .routes
            .iter()
            .filter(|(_, route)| keeps(node, route) && route.keeper() == Some(node))
            .map(|(key, _)| *key)
            .collect();
        let shards = self.clone();
        let stored = task::spawn_blocking(move || {
            kept.into_iter()
                .filter_map(|(class, shard)| {
                    let bytes = shards.with_store(class, shard, |store| store.stored_bytes());
                    let failure = bytes.as_ref().err();
                    lock(&shards.0.unread).update(
                        (class, shard),
                        &format!("reading the size of shard {shard} of durable class {class}"),
                        failure.map(|error| error.report().to_string()),
                    );
                    bytes.ok().map(|bytes| ((class, shard), bytes))
                })
                .collect()
        })
        .await?;
        Ok(self.0.keys.meters().report(stored))
    }

    pub fn reported(&self, sequence: u64) {
        self.0.keys.meters().taken(sequence);
    }

    // The alarms of a shard's objects, for the shard's owner, once its
    // worker claimed the shard's generation and so holds the newest version
    // of every object.
    pub async fn alarms(
        &self,
        caller: Caller,
        class: DurableClassId,
        shard: u16,
        generation: u64,
    ) -> Result<Vec<StoredAlarm>> {
        let route = self.owned_shard(caller, class, shard, generation)?;
        self.ready(&route).await?;
        self.with_claimed(route, |store| store.alarms()).await
    }

    // The durable sandbox that runs on this worker as `instance`, if one does.
    pub fn seat(&self, instance: InstanceId) -> Option<Seat> {
        lock(&self.0.table).seats.get(&instance).cloned()
    }

    // What the sandbox running here as `instance` needs to open its key's
    // storage, once its shard's replicas settled.
    pub async fn sandbox_seat(&self, instance: InstanceId) -> Result<SandboxSeat> {
        let seat = self.seat(instance).ok_or_else(|| {
            Error::not_found("this sandbox is no durable's with storage on this worker")
        })?;
        let route = self.sandbox_route(&seat).await?;
        Ok(SandboxSeat {
            class: seat.class,
            key: seat.key,
            shard: route.shard,
            generation: seat.generation,
            storage_mib: route.storage_mib,
        })
    }

    // The sandbox on this worker that holds `key` of `class`.
    pub fn seat_of(&self, class: DurableClassId, key: &str) -> Option<Seat> {
        lock(&self.0.table)
            .seats
            .values()
            .find(|seat| seat.class == class && seat.key == key)
            .cloned()
    }

    // Claims the object of a key whose sandbox runs here, at the key's
    // generation, at a majority of its shard's replicas, copies the newest
    // version to a majority, and answers with it. The replicas then refuse
    // the commits of the key's older sandboxes.
    pub async fn object(&self, seat: &Seat) -> Result<Loaded> {
        self.lease()?;
        let writer = Writer {
            generation: seat.generation,
            claim: self.next_claim(),
        };
        let route = self.sandbox_route(seat).await?;
        let name = object_name(&seat.key);
        let round = ClaimRound::new(None, writer, seat.since, &route.replicas, &[]);
        let object = ObjectClaim {
            key: seat.key.clone(),
            writer,
        };
        let round = self.ask(&route, round, Some(object)).await;
        let mut file = None;
        for transfer in round.plan()? {
            file = Some(self.spread(&route, &round, &transfer, None).await?);
        }

        let newest = round.newest(&name);
        if file.is_none()
            && let Some((version, holders)) = &newest
        {
            file = Some(self.fetch_any(&route, holders, &name, *version).await?);
        }

        let version = newest.map(|(version, _)| round.stamp(version));
        let bytes = file.as_ref().map_or(0, |file| len_u64(file.data.len()));
        lock(&self.0.objects).insert(
            (seat.class, seat.key.clone()),
            Held {
                writer,
                shard_generation: route.generation,
                version,
                bytes,
            },
        );
        self.0
            .keys
            .meters()
            .key_size(seat.class, &seat.key, seat.generation, bytes);
        Ok(Loaded {
            sequence: version.map_or(0, |version| version.sequence),
            // What a removed key of the same name stored reads as nothing.
            file: file.filter(|file| file.object.version.generation >= seat.since),
        })
    }

    // Above that of every claim this worker made before, also before a
    // restart, since it starts at the clock.
    fn next_claim(&self) -> u64 {
        let mut last = lock(&self.0.last_claim);
        *last = (*last + 1).max(UnixMillis::now().as_ms());
        *last
    }

    // Sends a commit of a key's sandbox to its shard's replicas, and answers
    // once a majority have it. The commit carries the key's generation, and
    // follows the version this worker last claimed or committed.
    pub async fn commit_object(&self, seat: &Seat, commit: Commit) -> Result<Acknowledged> {
        self.lease()?;
        if commit.class != seat.class
            || commit.key != seat.key
            || commit.generation != seat.generation
            || Some(commit.shard) != seat.shard
        {
            return Err(Error::denied(format!(
                "a sandbox of durable {}/{} at generation {} commits only to its own key",
                seat.class, seat.key, seat.generation
            )));
        }

        let route = self.sandbox_route(seat).await?;
        let started = Instant::now();
        let name = (seat.class, seat.key.clone());
        let current = |held: &Held| {
            held.writer.generation == seat.generation && held.shard_generation == route.generation
        };
        let known = lock(&self.0.objects).get(&name).copied().filter(current);
        let held = if let Some(held) = known {
            held
        } else {
            // The shard's replicas changed since the claim, or this worker
            // restarted: claim again, which fences any older sandbox.
            self.object(seat).await?;
            lock(&self.0.objects)
                .get(&name)
                .copied()
                .filter(current)
                .ok_or_else(|| Error::busy(format!("durable {}/{} moved", seat.class, seat.key)))?
        };
        if route.storage_full {
            refuse_growth(&commit, held.bytes)?;
        }

        let base = held.version;
        let last = base.map_or(0, |base| base.sequence);
        if commit.sequence != last + 1 {
            lock(&self.0.objects).remove(&name);
            return Err(Error::conflict(format!(
                "commit {} of durable {}/{} follows commit {last} at the replicas",
                commit.sequence, seat.class, seat.key
            )));
        }

        let commit = Arc::new(commit);
        let round = CommitRound::new(None, &route.replicas);
        let claim = held.writer.claim;
        let replicated = self
            .replicate(route, &commit, claim, base, round, None)
            .await;
        let mut objects = lock(&self.0.objects);
        match replicated {
            Ok(()) => {
                let bytes = commit.bytes();
                if let Some(current) = objects.get_mut(&name)
                    && current.writer == held.writer
                {
                    current.version = Some(Version::of(&commit, claim));
                    current.bytes = bytes;
                }

                self.0.keys.alarm(seat, commit.alarm_at);
                let meters = self.0.keys.meters();
                meters.commit(commit.class, commit.shard, started.elapsed());
                meters.key_size(seat.class, &seat.key, seat.generation, bytes);
                Ok(Acknowledged {
                    sequence: commit.sequence,
                })
            }
            // Whether it stays is decided by the next claim.
            Err(error) => {
                objects.remove(&name);
                Err(error)
            }
        }
    }

    // The route of the shard of a key whose sandbox runs here, once its
    // copy to new replicas, if any, is done.
    async fn sandbox_route(&self, seat: &Seat) -> Result<DurableRoute> {
        let Some(shard) = seat.shard else {
            return Err(Error::not_found(format!(
                "durable class {} keeps no storage",
                seat.class
            )));
        };
        let settled = poll_until_async(SETTLE_TIMEOUT, SETTLE_INTERVAL, || async {
            let route = self.find_route(seat.class, shard)?;
            let settled = route.fencing == Fencing::Key
                && route.project == seat.project
                && route.previous.is_empty()
                && !route.replicas.is_empty();
            Ok::<_, Error>(settled.then_some(route))
        })
        .await?;
        settled.ok_or_else(|| {
            Error::busy(format!(
                "shard {shard} of durable class {} has no settled replicas",
                seat.class
            ))
        })
    }

    // The version of every object of a shard that this worker keeps.
    pub fn inventory(
        &self,
        class: DurableClassId,
        shard: u16,
    ) -> Result<BTreeMap<String, Version>> {
        self.with_store(class, shard, |store| store.inventory())
    }

    // A copy of one object of a shard that this worker keeps, if it has it.
    pub fn copy_object(
        &self,
        class: DurableClassId,
        shard: u16,
        name: &str,
    ) -> Result<Option<(Object, File)>> {
        self.with_store(class, shard, |store| store.copy(&self.0.root, name))
    }

    // Takes an object of a lost shard, which comes back from a backup to this
    // worker first.
    pub fn restore_object(
        &self,
        class: DurableClassId,
        shard: u16,
        name: &str,
        object: &Object,
        content: &mut File,
    ) -> Result<()> {
        let route = lock(&self.0.table)
            .kept(self.node()?, (class, shard))
            .filter(|route| route.lost)
            .cloned()
            .ok_or_else(|| gone(class, shard))?;
        self.with_store(class, shard, |store| {
            store.accept(route.generation)?;
            store.install_file(name, object, content, limit_bytes(&route), route.fencing)
        })
    }

    // Answers a request from worker `from`, which holds `seat`, about a shard
    // this worker keeps.
    pub fn serve(&self, from: NodeId, request: &Request, seat: Option<&KeySeat>) -> Result<Reply> {
        let (class, shard) = request.shard();
        let node = self.node()?;
        let route = lock(&self.0.table)
            .kept(node, (class, shard))
            .cloned()
            .ok_or_else(|| {
                Error::conflict(format!(
                    "this worker keeps no replica of shard {shard} of durable class {class}"
                ))
            })?;
        let routed = Routed {
            project: route.project,
            generation: route.generation,
            keeper: route.keeper(),
            fencing: route.fencing,
            copying: !route.previous.is_empty(),
        };
        let limit = limit_bytes(&route);
        self.with_store(class, shard, |store| {
            replica::serve(store, routed, from, request, seat, limit)
        })
    }

    // Claims, at their current generations, the shards this worker owns
    // and hasn't claimed yet, so that a shard that moved here is copied
    // before its first request; and the key-fenced shards whose keeper it
    // is while they have new replicas to copy to.
    pub async fn claim_owned(&self) -> Vec<(ShardKey, Error)> {
        let (Ok(()), Ok(node)) = (self.lease(), self.node()) else {
            return Vec::new();
        };
        let owned: Vec<DurableRoute> = {
            let table = lock(&self.0.table);
            let claimed = lock(&self.0.claimed);
            table
                .routes
                .values()
                .filter(|route| {
                    !route.call_only
                        && route.keeper() == Some(node)
                        && (route.fencing == Fencing::Shard || !route.previous.is_empty())
                        && claimed.get(&(route.class, route.shard)) != Some(&route.generation)
                })
                .cloned()
                .collect()
        };
        let mut failures = Vec::new();
        for route in owned {
            if let Err(error) = self.claimed(&route).await {
                failures.push(((route.class, route.shard), error));
            }
        }
        failures
    }

    // The shards this worker claimed and copied to new replicas, which the
    // leader doesn't know yet.
    pub fn settled(&self) -> Vec<Settled> {
        let Ok(node) = self.node() else {
            return Vec::new();
        };
        let table = lock(&self.0.table);
        let claimed = lock(&self.0.claimed);
        table
            .routes
            .values()
            .filter(|route| {
                !route.call_only
                    && !route.previous.is_empty()
                    && route.keeper() == Some(node)
                    && claimed.get(&(route.class, route.shard)) == Some(&route.generation)
            })
            .map(|route| Settled {
                class: route.class,
                shard: route.shard,
                generation: route.generation,
            })
            .collect()
    }

    // Waits until this worker has claimed the shard at the route's
    // generation and the leader dropped the replicas before the change.
    async fn ready(&self, route: &DurableRoute) -> Result<()> {
        self.claimed(route).await?;
        let copying = || {
            Error::busy(format!(
                "shard {} of durable class {} is still being copied to its new replicas",
                route.shard, route.class
            ))
        };
        let settled = poll_until_async(SETTLE_TIMEOUT, SETTLE_INTERVAL, || async {
            let routes = &lock(&self.0.table).routes;
            match routes.get(&(route.class, route.shard)) {
                Some(current) if current.generation != route.generation => {
                    Err(Error::conflict(format!(
                        "shard {} of durable class {} moved to generation {}",
                        route.shard, route.class, current.generation
                    )))
                }
                Some(current) => Ok(current.previous.is_empty().then_some(())),
                None => Err(copying()),
            }
        })
        .await?;
        settled.ok_or_else(copying)
    }

    // Claims the shard at the route's generation, once.
    async fn claimed(&self, route: &DurableRoute) -> Result<()> {
        let key = (route.class, route.shard);
        if lock(&self.0.claimed).get(&key) == Some(&route.generation) {
            return Ok(());
        }

        let claiming = Arc::clone(lock(&self.0.claiming).entry(key).or_default());
        let _claiming = claiming.lock().await;
        if lock(&self.0.claimed).get(&key) == Some(&route.generation) {
            return Ok(());
        }

        self.claim(route).await?;
        lock(&self.0.claimed).insert(key, route.generation);
        Ok(())
    }

    // Claims the generation at a majority of the replicas, then copies the
    // newest version of each object to this worker and to every replica
    // that answered without it, until a majority hold it.
    async fn claim(&self, route: &DurableRoute) -> Result<()> {
        let local = self.node()?;
        // A key-fenced shard's versions carry their sandboxes' writers, which
        // the keeper's claim leaves as they are.
        let writer = match route.fencing {
            Fencing::Shard => Writer {
                generation: route.generation,
                claim: OWNER_CLAIM,
            },
            Fencing::Key => Writer::default(),
        };
        let round = ClaimRound::new(Some(local), writer, 0, &route.replicas, &route.previous);
        let round = self.ask(route, round, None).await;
        for transfer in round.plan()? {
            self.spread(route, &round, &transfer, Some(local)).await?;
        }
        Ok(())
    }

    // Copies the newest version of an object to the replicas that answered
    // without it, and answers with it once a majority hold it, `local` among
    // them when there is one.
    async fn spread(
        &self,
        route: &DurableRoute,
        round: &ClaimRound,
        transfer: &Transfer,
        local: Option<NodeId>,
    ) -> Result<ObjectFile> {
        let mut copy = self
            .fetch(route, transfer.source, &transfer.name, transfer.version)
            .await?;
        copy.object.version = transfer.stamped;
        let copy = Arc::new(copy);
        // The claim of a whole shard is no writer of its objects.
        let writer = local.is_none().then(|| round.writer());
        let mut copied = BTreeSet::new();
        for target in &transfer.targets {
            let install = Request::Install {
                class: route.class,
                shard: route.shard,
                generation: route.generation,
                name: transfer.name.clone(),
                writer,
                copy: Arc::clone(&copy),
            };
            if matches!(
                self.send(*target, install, COPY_TIMEOUT).await,
                Ok(Reply::Installed)
            ) {
                copied.insert(*target);
            }
        }

        if !transfer.durable(local, round.replicas(), &copied) {
            return Err(Error::busy(format!(
                "durable object {} of shard {} of class {} reached too few replicas",
                transfer.name, route.shard, route.class
            )));
        }
        Ok(Arc::unwrap_or_clone(copy))
    }

    // Sends a claim to every target of `round` and takes their answers. A
    // claim of a key's object goes on soon after a majority answered, since
    // the next commit finds the replicas that are behind; one of the whole
    // shard waits for each replica, so that a new one gets its copies.
    async fn ask(
        &self,
        route: &DurableRoute,
        mut round: ClaimRound,
        object: Option<ObjectClaim>,
    ) -> ClaimRound {
        let early = object.is_some();
        let nodes = round.targets();
        let request = Request::Claim {
            class: route.class,
            shard: route.shard,
            generation: route.generation,
            object,
        };
        let send = |node| {
            let (shards, request) = (self.clone(), request.clone());
            async move { shards.send(node, request, REQUEST_TIMEOUT).await }
        };
        let take = |node, reply| {
            round.receive(node, reply);
            early && round.is_decided()
        };
        capsid_quorum::ask(nodes, send, take, CLAIM_GRACE).await;
        round
    }

    // A whole copy of the object `name` at `version` from worker `source`,
    // this one included.
    async fn fetch(
        &self,
        route: &DurableRoute,
        source: NodeId,
        name: &str,
        version: Version,
    ) -> Result<ObjectFile> {
        let copy = self.export_from(route, source, name).await?;
        copy.filter(|copy| copy.object.version == version)
            .ok_or_else(|| {
                Error::busy(format!(
                    "worker {source} no longer holds durable object {name} at {version:?}"
                ))
            })
    }

    // A whole copy of the object `name` at `version` from the first of
    // `holders` that sends it.
    async fn fetch_any(
        &self,
        route: &DurableRoute,
        holders: &BTreeSet<NodeId>,
        name: &str,
        version: Version,
    ) -> Result<ObjectFile> {
        let mut failure = None;
        for holder in holders {
            match self.fetch(route, *holder, name, version).await {
                Ok(copy) => return Ok(copy),
                Err(error) => failure = Some(error),
            }
        }
        Err(failure
            .unwrap_or_else(|| Error::busy(format!("no replica sent durable object {name}"))))
    }

    // The request that copies the whole file of `key` for a commit of
    // `writer` from `source`: this worker, the owner's, or a replica that took
    // a key's commit.
    async fn copy_from(
        &self,
        route: &DurableRoute,
        source: NodeId,
        key: &str,
        writer: Writer,
    ) -> Result<Option<Request>> {
        let name = object_name(key);
        let copy = self.export_from(route, source, &name).await?;
        Ok(copy.map(|copy| Request::Install {
            class: route.class,
            shard: route.shard,
            generation: route.generation,
            name,
            writer: Some(writer),
            copy: Arc::new(copy),
        }))
    }

    // A whole copy of the object `name` from worker `source`; the owner's
    // worker reads its own replica directly.
    async fn export_from(
        &self,
        route: &DurableRoute,
        source: NodeId,
        name: &str,
    ) -> Result<Option<ObjectFile>> {
        if source == self.node()? && route.fencing == Fencing::Shard {
            let (shards, name) = (self.clone(), name.to_owned());
            let (class, shard) = (route.class, route.shard);
            return task::spawn_blocking(move || {
                shards.with_store(class, shard, |store| store.export(&name))
            })
            .await?;
        }

        let fetch = Request::Fetch {
            class: route.class,
            shard: route.shard,
            generation: route.generation,
            name: name.to_owned(),
        };
        match self.send(source, fetch, COPY_TIMEOUT).await? {
            Reply::Fetched { copy } => Ok(copy),
            _ => Ok(None),
        }
    }

    // Sends a request to a replica, this worker's own included.
    async fn send(&self, node: NodeId, request: Request, timeout: Duration) -> Result<Reply> {
        let (class, _) = request.shard();
        let pass = request
            .object()
            .and_then(|name| lock(&self.0.table).passes.get(&(class, name)).cloned());
        if node == self.node()? {
            let shards = self.clone();
            return task::spawn_blocking(move || {
                shards.serve(node, &request, pass.as_ref().map(|pass| &pass.seat))
            })
            .await?;
        }

        let message = Message {
            request,
            voucher: pass.map(|pass| pass.voucher),
        };
        capsid_quorum::send(&*self.0.peers, node, message, timeout).await
    }

    // Sends a request in the background; its answer comes on `replies`.
    fn deliver(
        &self,
        node: NodeId,
        request: Request,
        timeout: Duration,
        replies: mpsc::UnboundedSender<Answer>,
    ) {
        let shards = self.clone();
        task::spawn(async move {
            let reply = shards.send(node, request, timeout).await;
            let _ = replies.send((node, reply));
        });
    }

    fn node(&self) -> Result<NodeId> {
        lock(&self.0.node)
            .ok_or_else(|| Error::busy("this worker has no durable routes from its controller yet"))
    }

    fn with_store<T>(
        &self,
        class: DurableClassId,
        shard: u16,
        use_store: impl FnOnce(&mut ShardStore) -> Result<T>,
    ) -> Result<T> {
        let node = self.node()?;
        let slot = {
            let table = lock(&self.0.table);
            if table.kept(node, (class, shard)).is_none() {
                return Err(gone(class, shard));
            }

            self.0.slots.slot((class, shard))
        };
        slot.with(|| ShardStore::open(&self.0.root, class, shard), use_store)?
            .ok_or_else(|| gone(class, shard))
    }

    // Runs `use_store` on the store of a shard whose route this worker's
    // host owns, at the route's generation.
    async fn with_claimed<T: Send + 'static>(
        &self,
        route: DurableRoute,
        use_store: impl FnOnce(&mut ShardStore) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let shards = self.clone();
        task::spawn_blocking(move || {
            shards.with_store(route.class, route.shard, |store| {
                store.claim(route.generation)?;
                use_store(store)
            })
        })
        .await?
    }
}

// A replica's answer to one request, or why none came.
type Answer = (NodeId, Result<Reply>);

// One commit's answers from the replicas. It tells the waiting guest as
// soon as the commit is durable or can't be, and goes on in the background
// to copy the object to replicas that answer they are behind: from the
// owner's worker, or for a key's sandbox from a replica that took the commit.
struct Follow {
    shards: Shards,

    route: DurableRoute,

    key: String,

    writer: Writer,

    round: CommitRound,

    sent: mpsc::UnboundedSender<Answer>,

    replies: mpsc::UnboundedReceiver<Answer>,
}

impl Follow {
    async fn run(mut self, first: Option<Outcome>, outcome: oneshot::Sender<Outcome>) {
        let mut waiter = Some(outcome);
        let mut decided = first;
        loop {
            if let Some(outcome) = decided.take()
                && let Some(waiter) = waiter.take()
            {
                let _ = waiter.send(outcome);
            }

            if let Some(CopyStep { source, target }) = self.round.next_copy() {
                let copy = self
                    .shards
                    .copy_from(&self.route, source, &self.key, self.writer);
                match copy.await {
                    Ok(Some(request)) => {
                        self.shards
                            .deliver(target, request, COPY_TIMEOUT, self.sent.clone());
                    }
                    _ => decided = self.round.receive(target, None),
                }

                continue;
            }

            if !self.round.is_waiting() {
                return;
            }

            let Some((node, reply)) = self.replies.recv().await else {
                return;
            };
            decided = self.round.receive(node, reply.as_ref().ok());
        }
    }
}

// Refuses a worker that `clients` doesn't name as one that binds `class`. It
// tries again, since the routes here may be older than its sandbox.
pub fn check_client(from: NodeId, class: DurableClassId, clients: &[NodeId]) -> Result<()> {
    if !clients.contains(&from) {
        return Err(Error::busy(format!(
            "no sandbox or script on worker {from} binds durable class {class}"
        )));
    }
    Ok(())
}

fn gone(class: DurableClassId, shard: u16) -> Error {
    Error::conflict(format!(
        "this worker no longer keeps shard {shard} of durable class {class}"
    ))
}

fn limit_bytes(route: &DurableRoute) -> u64 {
    u64::from(route.storage_mib) * MIB
}

fn check_kept(route: &DurableRoute) -> Result<()> {
    if route.lost {
        return Err(Error::conflict(format!(
            "shard {} of durable class {} is lost: every worker that kept its storage is gone",
            route.shard, route.class
        )));
    }
    Ok(())
}

fn check_generation(route: &DurableRoute, generation: u64) -> Result<()> {
    if route.generation != generation {
        return Err(Error::conflict(format!(
            "shard {} of durable class {} is at generation {}, not {generation}",
            route.shard, route.class, route.generation
        )));
    }
    Ok(())
}

fn check_key_shard(route: &DurableRoute, key: &str, shard: u16) -> Result<()> {
    let expected = shard_of(key, route.shards);
    if expected != shard {
        return Err(Error::conflict(format!(
            "durable key {key:?} of class {} belongs to shard {expected}, not {shard}",
            route.class
        )));
    }
    Ok(())
}

// Refuses a commit that would make an object hold more than its `held`
// bytes while its project's durables are over their quota; one that keeps
// or shrinks it goes on, so a full project can still delete.
fn refuse_growth(commit: &Commit, held: u64) -> Result<()> {
    let bytes = commit.bytes();
    if bytes > held {
        return Err(Error::storage_full(format!(
            "durable {}/{} would grow from {held} to {bytes} bytes while its project's durables hold more than its durable_mib quota",
            commit.class, commit.key
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
