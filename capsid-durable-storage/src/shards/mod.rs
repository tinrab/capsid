use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{ErrorReport as _, millis, sync::lock, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DurableClassId, InstanceId, NodeId, ProjectId,
    durable::{OWNER_LEASE_MS, ObjectCall, Settled, shard_of},
    private_network::{DurableRoute, Endpoint, Routes},
};
use capsid_protocol::durable::{Acknowledged, Commit, StoredAlarm};
use tokio::{
    sync::{Mutex as AsyncMutex, mpsc, oneshot},
    task, time,
};

use crate::{
    replica::{self, ClaimRound, CommitRound, Next, Outcome, Reply, Request},
    shard::{Applied, ObjectFile, ShardStore, Stored, object_name, remove_others},
};

const OWNER_LEASE: Duration = Duration::from_millis(OWNER_LEASE_MS);

// How long a replica may take to answer a claim or a commit.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

// How long a replica may take to send or take a whole object.
const COPY_TIMEOUT: Duration = Duration::from_secs(120);

// How long a new owner waits for the leader to record that it copied a shard
// to new replicas, and how often it looks.
const SETTLE_TIMEOUT: Duration = Duration::from_secs(10);

const SETTLE_INTERVAL: Duration = Duration::from_millis(100);

pub type Sending<'a> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;

// The way to the other workers that keep a shard's replicas.
pub trait Peers: Send + Sync {
    fn send(&self, node: NodeId, request: Request) -> Sending<'_>;
}

// The attempt that commits to or reads from a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Caller {
    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub project: ProjectId,
}

enum Slot {
    Closed,

    Open(ShardStore),

    // The worker no longer keeps the shard; the slot stays so that a request
    // already past the routes finds it gone.
    Removed,
}

type Key = (DurableClassId, u16);

// One lock for each shard, held while a request uses its files.
type Slots = BTreeMap<Key, Arc<Mutex<Slot>>>;

#[derive(Default)]
struct Table {
    routes: BTreeMap<Key, DurableRoute>,
}

impl Table {
    // The route of a shard that worker `node` keeps a replica of.
    fn kept(&self, node: NodeId, key: Key) -> Option<&DurableRoute> {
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

    peers: Arc<dyn Peers>,

    // Locked before `slots` wherever both are.
    table: Mutex<Table>,

    // When the worker last heard from its controller: the start of the last
    // heartbeat that it answered.
    contact: Mutex<Option<Instant>>,

    slots: Mutex<Slots>,

    // The generation at which this worker claimed each shard it owns.
    claimed: Mutex<BTreeMap<Key, u64>>,

    // One claim at a time for each shard.
    claiming: Mutex<BTreeMap<Key, Arc<AsyncMutex<()>>>>,
}

// The durable shards a worker keeps: the routes its controller sent, its
// lease, each shard's files, and the replicas of the shards its hosts own.
#[derive(Clone)]
pub struct Shards(Arc<Inner>);

impl Shards {
    pub fn new(root: StateRoot, peers: Arc<dyn Peers>) -> Self {
        Self(Arc::new(Inner {
            root,
            node: Mutex::default(),
            peers,
            table: Mutex::default(),
            contact: Mutex::default(),
            slots: Mutex::default(),
            claimed: Mutex::default(),
            claiming: Mutex::default(),
        }))
    }

    // Takes the durable routes of worker `node`'s table, and deletes the
    // storage of the shards it no longer keeps, those of removed classes
    // among them.
    pub fn route(&self, node: NodeId, routes: &Routes) -> Result<()> {
        *lock(&self.0.node) = Some(node);
        let kept: BTreeSet<Key> = {
            let mut table = lock(&self.0.table);
            table.routes = routes
                .durables
                .iter()
                .map(|route| ((route.class, route.shard), route.clone()))
                .collect();
            let kept: BTreeSet<Key> = table
                .routes
                .iter()
                .filter(|(_, route)| keeps(node, route))
                .map(|(key, _)| *key)
                .collect();
            // A request in progress finishes before its shard is marked.
            let slots: Vec<(Key, Arc<Mutex<Slot>>)> = lock(&self.0.slots)
                .iter()
                .map(|(key, slot)| (*key, Arc::clone(slot)))
                .collect();
            for (key, slot) in slots {
                let mut slot = lock(&slot);
                if !kept.contains(&key) {
                    *slot = Slot::Removed;
                } else if matches!(*slot, Slot::Removed) {
                    *slot = Slot::Closed;
                }
            }

            lock(&self.0.claimed).retain(|key, generation| {
                table.routes.get(key).is_some_and(|route| {
                    route.generation == *generation
                        && route.owner.is_some_and(|owner| owner.node == node)
                })
            });
            kept
        };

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
    pub fn lease(&self) -> Result<()> {
        let contact = *lock(&self.0.contact);
        match contact {
            Some(at) if at.elapsed() < OWNER_LEASE => Ok(()),
            Some(at) => Err(Error::busy(format!(
                "this worker last reached its controller {} ms ago, past its {OWNER_LEASE_MS} ms lease on durable shards",
                millis(at.elapsed())
            ))),
            None => Err(Error::busy(
                "this worker has not reached its controller yet, so it holds no lease on durable shards",
            )),
        }
    }

    // The route of a shard that `caller` owns at `generation`, where `key`
    // belongs, while the worker's lease holds.
    pub fn owned(
        &self,
        caller: Caller,
        class: DurableClassId,
        shard: u16,
        generation: u64,
        key: &str,
    ) -> Result<DurableRoute> {
        let route = self.owned_shard(caller, class, shard, generation)?;
        let expected = shard_of(key, route.shards);
        if expected != shard {
            return Err(Error::conflict(format!(
                "durable key {key:?} of class {class} belongs to shard {expected}, not {shard}"
            )));
        }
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
        let route = lock(&self.0.table)
            .routes
            .get(&(class, shard))
            .cloned()
            .ok_or_else(|| {
                Error::conflict(format!(
                    "this worker has no route to shard {shard} of durable class {class}"
                ))
            })?;
        let node = self.node()?;
        let owns = !route.call_only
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

        if route.generation != generation {
            return Err(Error::conflict(format!(
                "shard {shard} of durable class {class} is at generation {}, not {generation}",
                route.generation
            )));
        }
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
        Ok(route.clone())
    }

    // The owner, on worker `node`, of the shard that a request for `call`
    // names, while it holds the shard at the call's generation and the
    // worker's lease holds.
    pub fn serving(&self, node: NodeId, call: &ObjectCall) -> Result<Endpoint> {
        self.lease()?;
        let route = lock(&self.0.table)
            .routes
            .get(&(call.class, call.shard))
            .cloned()
            .ok_or_else(|| {
                Error::conflict(format!(
                    "this worker has no route to shard {} of durable class {}",
                    call.shard, call.class
                ))
            })?;
        let owner = route
            .owner
            .filter(|owner| owner.node == node && !route.call_only)
            .ok_or_else(|| {
                Error::conflict(format!(
                    "shard {} of durable class {} has no owner on this worker",
                    call.shard, call.class
                ))
            })?;
        if route.generation != call.generation {
            return Err(Error::conflict(format!(
                "shard {} of durable class {} is at generation {}, not {}",
                call.shard, call.class, route.generation, call.generation
            )));
        }

        let expected = shard_of(&call.key, route.shards);
        if expected != call.shard {
            return Err(Error::conflict(format!(
                "durable key {:?} of class {} belongs to shard {expected}, not {}",
                call.key, call.class, call.shard
            )));
        }
        Ok(owner)
    }

    // Applies a commit from the shard's owner to this worker's replica, and
    // answers once a majority of the shard's replicas have it.
    pub async fn commit(&self, caller: Caller, commit: Commit) -> Result<Acknowledged> {
        let route = self.owned(
            caller,
            commit.class,
            commit.shard,
            commit.generation,
            &commit.key,
        )?;
        self.ready(&route).await?;
        let limit = limit_bytes(&route);
        let commit = Arc::new(commit);
        let base = {
            let (shards, commit) = (self.clone(), Arc::clone(&commit));
            task::spawn_blocking(move || {
                shards.with_store(commit.class, commit.shard, |store| {
                    store.claim(commit.generation, route.generation)?;
                    let base = store.version(&object_name(&commit.key))?;
                    let last = base.map_or(0, |base| base.sequence);
                    if commit.sequence != last + 1 {
                        return Err(Error::conflict(format!(
                            "commit {} of durable {}/{} follows commit {last} here",
                            commit.sequence, commit.class, commit.key
                        )));
                    }

                    match store.apply(&commit, base, limit)? {
                        Applied::Applied => Ok(base),
                        Applied::Behind => Err(Error::conflict(format!(
                            "durable {}/{} changed during its commit",
                            commit.class, commit.key
                        ))),
                    }
                })
            })
            .await??
        };

        let local = self.node()?;
        let mut round = CommitRound::new(local, &route.replicas);
        let first = round.receive(local, Some(&Reply::Applied));
        let apply = Request::Apply {
            base,
            commit: Arc::clone(&commit),
        };
        let (sent, replies) = mpsc::unbounded_channel();
        let targets: Vec<NodeId> = round
            .targets()
            .into_iter()
            .filter(|node| *node != local)
            .collect();
        for node in &targets {
            self.deliver(*node, apply.clone(), REQUEST_TIMEOUT, sent.clone());
        }

        let (outcome, done) = oneshot::channel();
        let follow = Follow {
            shards: self.clone(),
            route,
            key: commit.key.clone(),
            round,
            sent,
            replies,
            outstanding: targets.len(),
        };
        task::spawn(follow.run(first, outcome));
        let outcome = done
            .await
            .map_err(|error| Error::internal("a commit's replication ended").with_source(error))?;
        outcome.into_result(&format!(
            "commit {} of durable {}/{}",
            commit.sequence, commit.class, commit.key
        ))?;
        Ok(Acknowledged {
            sequence: commit.sequence,
        })
    }

    // Reads an object's database for the shard's owner, once its worker
    // claimed the shard's generation.
    pub async fn read(
        &self,
        caller: Caller,
        class: DurableClassId,
        key: &str,
        shard: u16,
        generation: u64,
    ) -> Result<Option<Stored>> {
        let route = self.owned(caller, class, shard, generation, key)?;
        self.ready(&route).await?;
        let (shards, key) = (self.clone(), key.to_owned());
        task::spawn_blocking(move || {
            shards.with_store(class, shard, |store| {
                store.claim(generation, route.generation)?;
                store.read(&key)
            })
        })
        .await?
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
        let shards = self.clone();
        task::spawn_blocking(move || {
            shards.with_store(class, shard, |store| {
                store.claim(generation, route.generation)?;
                store.alarms()
            })
        })
        .await?
    }

    // Answers a request from worker `from` about a shard this worker keeps.
    pub fn serve(&self, from: NodeId, request: &Request) -> Result<Reply> {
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
        let owner = route.owner.map(|owner| owner.node);
        let limit = limit_bytes(&route);
        self.with_store(class, shard, |store| {
            replica::serve(store, route.generation, owner, from, request, limit)
        })
    }

    // Claims, at their current generations, the shards this worker owns
    // and hasn't claimed yet, so that a shard that moved here is copied
    // before its first request.
    pub async fn claim_owned(&self) -> Vec<(Key, Error)> {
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
                        && route.owner.is_some_and(|owner| owner.node == node)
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
                    && route.owner.is_some_and(|owner| owner.node == node)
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
        let key = (route.class, route.shard);
        let started = Instant::now();
        loop {
            let current = lock(&self.0.table).routes.get(&key).cloned();
            match current {
                Some(current) if current.generation != route.generation => {
                    return Err(Error::conflict(format!(
                        "shard {} of durable class {} moved to generation {}",
                        route.shard, route.class, current.generation
                    )));
                }
                Some(current) if current.previous.is_empty() => return Ok(()),
                Some(_) if started.elapsed() < SETTLE_TIMEOUT => {
                    time::sleep(SETTLE_INTERVAL).await;
                }
                _ => {
                    return Err(Error::busy(format!(
                        "shard {} of durable class {} is still being copied to its new replicas",
                        route.shard, route.class
                    )));
                }
            }
        }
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
        let mut round = ClaimRound::new(local, &route.replicas, &route.previous);
        let request = Request::Claim {
            class: route.class,
            shard: route.shard,
            generation: route.generation,
        };
        let (sent, mut replies) = mpsc::unbounded_channel();
        let targets = round.targets();
        for node in &targets {
            self.deliver(*node, request.clone(), REQUEST_TIMEOUT, sent.clone());
        }

        drop(sent);
        let mut answers = Vec::new();
        while let Some((node, reply)) = replies.recv().await {
            match &reply {
                Ok(Reply::Claimed { .. }) => {}
                Ok(other) => answers.push(format!("worker {node} answered {other:?}")),
                Err(error) => answers.push(format!("worker {node}: {}", error.report())),
            }

            round.receive(node, reply.as_ref().ok());
        }

        let plan = round.plan().map_err(|error| {
            if answers.is_empty() {
                error
            } else {
                Error::busy(format!("{}; {}", error.report(), answers.join("; ")))
            }
        })?;
        for transfer in plan {
            let copy = if transfer.source == local {
                self.export_named(route, &transfer.name).await?
            } else {
                let fetch = Request::Fetch {
                    class: route.class,
                    shard: route.shard,
                    generation: route.generation,
                    name: transfer.name.clone(),
                };
                match self.send(transfer.source, fetch, COPY_TIMEOUT).await? {
                    Reply::Fetched { copy: Some(copy) } if copy.version == transfer.version => {
                        Some(copy)
                    }
                    _ => None,
                }
            };
            let Some(copy) = copy else {
                return Err(Error::busy(format!(
                    "worker {} no longer holds durable object {} at {:?}",
                    transfer.source, transfer.name, transfer.version
                )));
            };

            let copy = Arc::new(copy);
            let mut copied = BTreeSet::new();
            for target in &transfer.targets {
                let install = Request::Install {
                    class: route.class,
                    shard: route.shard,
                    generation: route.generation,
                    name: transfer.name.clone(),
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
        }
        Ok(())
    }

    // The request that copies this worker's whole file of `key`.
    async fn export(&self, route: &DurableRoute, key: &str) -> Result<Option<Request>> {
        let copy = self.export_named(route, &object_name(key)).await?;
        Ok(copy.map(|copy| Request::Install {
            class: route.class,
            shard: route.shard,
            generation: route.generation,
            name: object_name(key),
            copy: Arc::new(copy),
        }))
    }

    async fn export_named(&self, route: &DurableRoute, name: &str) -> Result<Option<ObjectFile>> {
        let (shards, name) = (self.clone(), name.to_owned());
        let (class, shard) = (route.class, route.shard);
        task::spawn_blocking(move || shards.with_store(class, shard, |store| store.export(&name)))
            .await?
    }

    // Sends a request to a replica, this worker's own included.
    async fn send(&self, node: NodeId, request: Request, timeout: Duration) -> Result<Reply> {
        if node == self.node()? {
            let shards = self.clone();
            return task::spawn_blocking(move || shards.serve(node, &request)).await?;
        }

        time::timeout(timeout, self.0.peers.send(node, request))
            .await
            .map_err(|elapsed| {
                Error::busy(format!("replica worker {node} did not answer in time"))
                    .with_source(elapsed)
            })?
    }

    // Sends a request in the background; its answer comes on `replies`.
    fn deliver(
        &self,
        node: NodeId,
        request: Request,
        timeout: Duration,
        replies: mpsc::UnboundedSender<(NodeId, Result<Reply>)>,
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

            Arc::clone(
                lock(&self.0.slots)
                    .entry((class, shard))
                    .or_insert_with(|| Arc::new(Mutex::new(Slot::Closed))),
            )
        };
        let mut slot = lock(&slot);
        if matches!(*slot, Slot::Closed) {
            *slot = Slot::Open(ShardStore::open(&self.0.root, class, shard)?);
        }

        let Slot::Open(store) = &mut *slot else {
            return Err(gone(class, shard));
        };
        use_store(store)
    }
}

type Replies = (NodeId, Result<Reply>);

// One commit's answers from the other replicas. It tells the waiting guest
// as soon as the commit is durable or can't be, and goes on in the
// background to copy the object to replicas that answer they are behind.
struct Follow {
    shards: Shards,
    route: DurableRoute,
    key: String,
    round: CommitRound,
    sent: mpsc::UnboundedSender<Replies>,
    replies: mpsc::UnboundedReceiver<Replies>,
    outstanding: usize,
}

impl Follow {
    async fn run(mut self, first: Next, outcome: oneshot::Sender<Outcome>) {
        let mut outcome = Some(outcome);
        let mut next = first;
        loop {
            match next {
                Next::Done(done) => {
                    if let Some(outcome) = outcome.take() {
                        let _ = outcome.send(done);
                    }
                }
                Next::Copy(node) => {
                    let Ok(Some(request)) = self.shards.export(&self.route, &self.key).await else {
                        next = self.round.receive(node, None);
                        continue;
                    };
                    self.outstanding += 1;
                    self.shards
                        .deliver(node, request, COPY_TIMEOUT, self.sent.clone());
                }
                Next::Wait => {}
            }

            if self.outstanding == 0 {
                return;
            }

            let Some((node, reply)) = self.replies.recv().await else {
                return;
            };
            self.outstanding -= 1;
            next = self.round.receive(node, reply.as_ref().ok());
        }
    }
}

fn gone(class: DurableClassId, shard: u16) -> Error {
    Error::conflict(format!(
        "this worker no longer keeps shard {shard} of durable class {class}"
    ))
}

fn limit_bytes(route: &DurableRoute) -> u64 {
    u64::from(route.storage_mib) * MIB
}

#[cfg(test)]
mod tests;
