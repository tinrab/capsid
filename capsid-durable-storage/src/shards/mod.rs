use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_core::{millis, sync::lock, units::MIB};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DurableClassId, InstanceId, NodeId, ProjectId,
    durable::{OWNER_LEASE_MS, ObjectCall, shard_of},
    private_network::{DurableRoute, Endpoint, Routes},
};
use capsid_protocol::durable::{Acknowledged, Commit};

use crate::shard::{ShardStore, Stored, remove_class};

const OWNER_LEASE: Duration = Duration::from_millis(OWNER_LEASE_MS);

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

    // Its class was removed; the slot stays so that a request already past
    // the routes finds it gone.
    Removed,
}

// One lock for each shard, held while a commit or read uses its files.
type Slots = BTreeMap<(DurableClassId, u16), Arc<Mutex<Slot>>>;

#[derive(Default)]
struct Table {
    routes: BTreeMap<(DurableClassId, u16), DurableRoute>,

    removed: BTreeSet<DurableClassId>,
}

struct Inner {
    root: StateRoot,

    // Locked before `slots` wherever both are.
    table: Mutex<Table>,

    // When the worker last heard from its controller: the start of the last
    // heartbeat that it answered.
    contact: Mutex<Option<Instant>>,

    slots: Mutex<Slots>,
}

// The durable shards a worker keeps: the routes its controller sent, its
// lease, and each shard's files.
#[derive(Clone)]
pub struct Shards(Arc<Inner>);

impl Shards {
    pub fn new(root: StateRoot) -> Self {
        Self(Arc::new(Inner {
            root,
            table: Mutex::default(),
            contact: Mutex::default(),
            slots: Mutex::default(),
        }))
    }

    // Takes the durable routes of the worker's table, and deletes the
    // storage of the classes it lists as removed.
    pub fn route(&self, routes: &Routes) -> Result<()> {
        let removed: BTreeSet<DurableClassId> = routes.removed_durables.iter().copied().collect();
        {
            let mut table = lock(&self.0.table);
            table.routes = routes
                .durables
                .iter()
                .map(|route| ((route.class, route.shard), route.clone()))
                .collect();
            table.removed.clone_from(&removed);
            // A commit in progress finishes before its shard is marked.
            let slots: Vec<Arc<Mutex<Slot>>> = lock(&self.0.slots)
                .iter()
                .filter(|((class, _), _)| removed.contains(class))
                .map(|(_, slot)| Arc::clone(slot))
                .collect();
            for slot in slots {
                *lock(&slot) = Slot::Removed;
            }
        }

        for class in removed {
            remove_class(&self.0.root, class)?;
        }
        Ok(())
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
        let owns = !route.call_only
            && route.owner.is_some_and(|owner| {
                owner.instance == caller.instance && owner.attempt == caller.attempt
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

        let expected = shard_of(key, route.shards);
        if expected != shard {
            return Err(Error::conflict(format!(
                "durable key {key:?} of class {class} belongs to shard {expected}, not {shard}"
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

    // Applies a commit from the shard's owner.
    pub fn commit(&self, caller: Caller, commit: &Commit) -> Result<Acknowledged> {
        let route = self.owned(
            caller,
            commit.class,
            commit.shard,
            commit.generation,
            &commit.key,
        )?;
        let limit = u64::from(route.storage_mib) * MIB;
        self.with_store(commit.class, commit.shard, |store| {
            store.commit(commit, route.generation, limit)
        })
    }

    // Reads an object's database for the shard's owner, which claims the
    // shard's generation by it.
    pub fn read(
        &self,
        caller: Caller,
        class: DurableClassId,
        key: &str,
        shard: u16,
        generation: u64,
    ) -> Result<Option<Stored>> {
        let route = self.owned(caller, class, shard, generation, key)?;
        self.with_store(class, shard, |store| {
            store.claim(generation, route.generation)?;
            store.read(key)
        })
    }

    fn with_store<T>(
        &self,
        class: DurableClassId,
        shard: u16,
        use_store: impl FnOnce(&mut ShardStore) -> Result<T>,
    ) -> Result<T> {
        let removed = || Error::conflict(format!("durable class {class} was removed"));
        let slot = {
            let table = lock(&self.0.table);
            if table.removed.contains(&class) {
                return Err(removed());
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
            return Err(removed());
        };
        use_store(store)
    }
}

#[cfg(test)]
mod tests;
