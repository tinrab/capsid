use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::Duration,
};

use capsid_core::units::MIB;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DURABLE_KEY, DurableClassId, Instance, InstanceId, NodeId, ProjectId,
    cluster::Labels,
    durable::{
        Backing, ClassState, DEFAULT_STORAGE_MIB, DurableClass, FAILOVER_MARGIN_MS, MoveReason,
        OWNER_LEASE_MS, SHARD_REPLICAS, Settled, Shard, ShardReport, shard_of,
    },
    edge::ShardRoute,
    event::Detail,
    private_network::{DurableRoute, Endpoint, Fencing, Seat},
    project::Limit,
    script::{HostClass, MeterReport, OwnedShard},
    time::UnixMillis,
    usage::{MILLI, Meter},
    workload::UpdatePhase,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, drain, durables, events, failure,
        measures::{Counted, Counter},
        metering::{self, Ledger, Owner},
        projects,
        scripts::{NODE_HOST_PROJECTS, host_instances, project_host},
    },
    named,
    scope::{Scope, in_scope},
};

// How long a shard stays with a new owner before it may move again to even
// out the hosts' shares.
const SETTLE_GRACE: Duration = Duration::from_secs(30);

// How long a worker must have been silent before the leader moves the shards
// its hosts own and replaces its replicas, or starts its durable sandboxes
// elsewhere: past its lease, by a margin.
const GONE_MS: u64 = OWNER_LEASE_MS + FAILOVER_MARGIN_MS;

const INSERT_SHARD: &str =
    "INSERT INTO durable_shards (class, idx, generation, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_SHARD: &str =
    "UPDATE durable_shards SET generation = ?3, record = ?4 WHERE class = ?1 AND idx = ?2";

const SHARDS: &str = "SELECT record FROM durable_shards WHERE class = ?1 ORDER BY idx";

const OWNED: &str = "
    SELECT record FROM durable_shards
    WHERE class = ?1 AND json_extract(record, '$.owner.attempt') = ?2
    ORDER BY idx";

const DROP_SHARDS: &str = "DELETE FROM durable_shards WHERE class = ?1";

// Every live class with storage, in every project: each script class, and
// each image class with `storage_mib`.
const STORAGE_CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE state <> 'removed'
        AND (json_extract(record, '$.spec.script') IS NOT NULL
            OR json_extract(record, '$.spec.storage_mib') IS NOT NULL)
    ORDER BY rowid";

const PROJECT_SCRIPT_CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.spec.script') IS NOT NULL
    ORDER BY name";

// The shards a node owns or keeps a replica of.
const NODE_SHARDS: &str = "
    SELECT record FROM durable_shards
    WHERE json_extract(record, '$.owner.node') = ?1
        OR EXISTS (SELECT 1 FROM json_each(record, '$.replicas') WHERE value = ?1)
        OR EXISTS (SELECT 1 FROM json_each(record, '$.previous') WHERE value = ?1)
    ORDER BY class, idx";

const ALL_SHARDS: &str = "SELECT record FROM durable_shards ORDER BY class, idx";

// What the shards of the live classes of the projects in a scope hold.
const STORED: &str = concat!(
    "SELECT COALESCE(SUM(json_extract(s.record, '$.stored_bytes')), 0) FROM durable_shards s
    JOIN durable_classes c ON c.id = s.class
    WHERE c.state <> 'removed' AND (",
    in_scope!("c.project", "?1"),
    ")"
);

const SHARD: &str = "SELECT record FROM durable_shards WHERE class = ?1 AND idx = ?2";

const INSTANCE_OWNS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durable_shards WHERE json_extract(record, '$.owner.instance') = ?1)";

const INSTANCE_BY_CREATION: &str = "SELECT record FROM instances WHERE creation_request = ?1";

const NODE_OWNS: &str = "
    SELECT EXISTS(SELECT 1 FROM durable_shards WHERE json_extract(record, '$.owner.node') = ?1)";

// Removed classes with storage stay until the reaper deletes them, which is
// how long workers are told to delete their storage.
const REMOVED_STORAGE_CLASSES: &str = "
    SELECT id FROM durable_classes
    WHERE state = 'removed'
        AND (json_extract(record, '$.spec.script') IS NOT NULL
            OR json_extract(record, '$.spec.storage_mib') IS NOT NULL)
    ORDER BY rowid";

const STORAGE_CLASS_EXISTS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durable_classes
        WHERE state <> 'removed'
            AND (json_extract(record, '$.spec.script') IS NOT NULL
                OR json_extract(record, '$.spec.storage_mib') IS NOT NULL))";

// Whether a worker runs an instance that may call durables.
const NODE_CALLS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM instances
        WHERE state <> 'removed' AND json_extract(record, '$.worker') = ?1
            AND json_array_length(record, '$.spec.durables') > 0)";

// The projects with an instance on a worker that may call durables.
const NODE_CALLER_PROJECTS: &str = "
    SELECT DISTINCT project FROM instances
    WHERE state <> 'removed' AND json_extract(record, '$.worker') = ?1
        AND json_array_length(record, '$.spec.durables') > 0";

pub(crate) fn of_class(connection: &Connection, class: DurableClassId) -> Result<Vec<Shard>> {
    records::list(connection, SHARDS, [class])
}

// The shards of a new class with storage, without owners or replicas.
pub(crate) fn create(connection: &Connection, class: &DurableClass, now: UnixMillis) -> Result<()> {
    for index in 0..class.spec.shard_count() {
        let shard = Shard {
            class: class.id,
            index,
            generation: 0,
            owner: None,
            replicas: Vec::new(),
            previous: Vec::new(),
            waiting: None,
            moved_at: now,
            stored_bytes: 0,
            sockets: 0,
        };
        records::execute(
            connection,
            INSERT_SHARD,
            params![
                shard.class,
                shard.index,
                shard.generation,
                records::encode(&shard)?
            ],
        )?;
    }
    Ok(())
}

// Drops a forgotten worker from every shard's replicas. A majority of the
// rest still holds every acknowledged commit: a commit reached a majority of
// all of them, and at most this one is gone from it.
pub(crate) fn forget(connection: &Connection, node: NodeId) -> Result<()> {
    for mut shard in records::list::<Shard>(connection, NODE_SHARDS, [node])? {
        let before = shard.clone();
        shard.replicas.retain(|replica| *replica != node);
        shard.previous.retain(|replica| *replica != node);
        if shard != before {
            save(connection, &shard)?;
        }
    }
    Ok(())
}

pub(crate) fn remove(connection: &Connection, class: DurableClassId) -> Result<()> {
    records::execute(connection, DROP_SHARDS, [class])?;
    Ok(())
}

fn save(connection: &Connection, shard: &Shard) -> Result<()> {
    records::update(
        connection,
        UPDATE_SHARD,
        params![
            shard.class,
            shard.index,
            shard.generation,
            records::encode(shard)?
        ],
        Resource::Durable,
        format!("{}/{}", shard.class, shard.index),
    )
}

// What the leader knows of a worker's contact with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerContact {
    pub node: NodeId,

    pub online: bool,

    // How long the leader has gone without hearing from it, at least; zero
    // while it is online.
    pub silent_ms: u64,

    // Its labels, as it last reported them.
    pub labels: Labels,
}

// Whether a worker is lost, or has been out of contact past its lease and a
// margin, so that what it ran may start on another.
pub(crate) fn gone(
    connection: &Connection,
    contacts: &[WorkerContact],
    node: NodeId,
) -> Result<bool> {
    if failure::lost(connection, node)? {
        return Ok(true);
    }

    Ok(contacts
        .iter()
        .find(|contact| contact.node == node)
        .is_some_and(|contact| !contact.online && contact.silent_ms >= GONE_MS))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reach {
    // Online, enrolled, and not draining: it may take hosts and replicas.
    Live,

    // Online, but emptying; its replicas move elsewhere when they can.
    Draining,

    // Out of contact for this long; past `GONE_MS` its lease has run out.
    Silent(u64),
}

impl Reach {
    fn reachable(self) -> bool {
        matches!(self, Self::Live | Self::Draining)
    }

    fn gone(self) -> bool {
        matches!(self, Self::Silent(ms) if ms >= GONE_MS)
    }
}

// The workers as the leader sees them in this pass, and how many replicas
// each keeps, to spread new ones.
struct Workers {
    reach: BTreeMap<NodeId, Reach>,

    load: BTreeMap<NodeId, usize>,
}

impl Workers {
    fn observe(connection: &Connection, contacts: &[WorkerContact]) -> Result<Self> {
        let mut reach = BTreeMap::new();
        for contact in contacts {
            let lost = failure::lost(connection, contact.node)?;
            let state = if !contact.online || lost {
                Reach::Silent(contact.silent_ms)
            } else if drain::draining(connection, contact.node)?.is_some() {
                Reach::Draining
            } else {
                Reach::Live
            };
            reach.insert(contact.node, state);
        }

        let mut load: BTreeMap<NodeId, usize> = BTreeMap::new();
        for shard in records::list::<Shard>(connection, ALL_SHARDS, [])? {
            for node in shard.replicas {
                *load.entry(node).or_default() += 1;
            }
        }
        Ok(Self { reach, load })
    }

    // A worker the leader has no report of counts as just gone silent.
    fn reach(&self, node: NodeId) -> Reach {
        self.reach.get(&node).copied().unwrap_or(Reach::Silent(0))
    }

    fn live(&self, node: NodeId) -> bool {
        self.reach(node) == Reach::Live
    }

    // Out of contact, but not yet past its lease and the margin.
    fn within_lease(&self, node: NodeId) -> bool {
        let reach = self.reach(node);
        !reach.reachable() && !reach.gone()
    }

    // Whether a majority of `replicas` answer the leader, or there are none.
    fn quorum(&self, replicas: &[NodeId]) -> bool {
        let reachable = replicas
            .iter()
            .filter(|node| self.reach(**node).reachable())
            .count();
        replicas.is_empty() || reachable >= majority(replicas.len())
    }

    // The owner's worker if the shard has an owner, then the replicas it had
    // that are not gone or draining, then the live workers that keep the
    // fewest replicas, up to `SHARD_REPLICAS`; draining replicas stay only
    // while nothing replaces them. Without an owner, the first replica keeps
    // the shard, and stays first while it lives.
    fn choose(&self, owner: Option<NodeId>, current: &[NodeId]) -> Vec<NodeId> {
        let mut chosen: Vec<NodeId> = owner.into_iter().collect();
        let kept = current.iter().copied().filter(|node| {
            Some(*node) != owner
                && matches!(self.reach(*node), Reach::Live | Reach::Silent(_))
                && !self.reach(*node).gone()
        });
        let mut fresh: Vec<NodeId> = self
            .reach
            .keys()
            .copied()
            .filter(|node| self.live(*node))
            .collect();
        fresh.sort_by_key(|node| (self.load.get(node).copied().unwrap_or_default(), *node));
        let draining = current
            .iter()
            .copied()
            .filter(|node| self.reach(*node) == Reach::Draining);
        for node in kept.chain(fresh).chain(draining) {
            if chosen.len() >= SHARD_REPLICAS {
                break;
            }

            if !chosen.contains(&node) {
                chosen.push(node);
            }
        }
        chosen
    }

    fn replace(&mut self, old: &[NodeId], new: &[NodeId]) {
        for node in old {
            if let Some(count) = self.load.get_mut(node) {
                *count = count.saturating_sub(1);
            }
        }

        for node in new {
            *self.load.entry(*node).or_default() += 1;
        }
    }
}

// As a shard's replicas acknowledge a commit and accept a claim.
fn majority(replicas: usize) -> usize {
    replicas / 2 + 1
}

fn same_set(a: &[NodeId], b: &[NodeId]) -> bool {
    let a: BTreeSet<NodeId> = a.iter().copied().collect();
    let b: BTreeSet<NodeId> = b.iter().copied().collect();
    a == b
}

// The project's script hosts that may own shards, each as its current
// attempt: they serve, run on live workers, and are not being replaced.
fn hosts(connection: &Connection, project: ProjectId, workers: &Workers) -> Result<Vec<Endpoint>> {
    let leaving = leaving_hosts(connection, project)?;
    let instances = host_instances(connection, project)?;
    Ok(instances
        .into_iter()
        .filter(|instance| {
            instance.serves_traffic()
                && workers.live(instance.worker)
                && !leaving.contains(&instance.id)
        })
        .map(|instance| Endpoint {
            instance: instance.id,
            attempt: instance.attempt,
            node: instance.worker,
        })
        .collect())
}

// The host instances that a rollout replaces or a scale-down retires, which
// hand their shards over before they stop.
fn leaving_hosts(connection: &Connection, project: ProjectId) -> Result<BTreeSet<InstanceId>> {
    let Some(workload) = project_host(connection, project)? else {
        return Ok(BTreeSet::new());
    };
    let mut leaving = BTreeSet::new();
    for replica in &workload.replicas {
        if let Some(rollout) = &replica.rollout
            && matches!(
                rollout.phase,
                UpdatePhase::Switching | UpdatePhase::Draining { .. } | UpdatePhase::Retiring
            )
        {
            leaving.insert(rollout.previous_instance);
        }

        for (request, ..) in replica.retirement_launches() {
            if let Some(instance) =
                records::get::<Instance>(connection, INSTANCE_BY_CREATION, [request])?
            {
                leaving.insert(instance.id);
            }
        }
    }
    Ok(leaving)
}

// Gives a shard a new owner and generation, with replicas chosen around the
// owner's worker. Until the owner has copied the shard to new replicas, the
// last replicas that held every acknowledged commit stay named.
fn give(shard: &mut Shard, owner: Endpoint, workers: &mut Workers, now: UnixMillis) {
    let replicas = workers.choose(Some(owner.node), &shard.replicas);
    renew(shard, replicas, workers);
    shard.owner = Some(owner);
    shard.moved_at = now;
    // The old owner's sockets closed; the new one reports its own.
    shard.sockets = 0;
}

// Records that a shard got a new owner, as an event of its class.
fn moved(
    connection: &Connection,
    class: &DurableClass,
    before: &Shard,
    after: &Shard,
    reason: MoveReason,
    now: UnixMillis,
) -> Result<()> {
    let Some(owner) = after.owner else {
        return Ok(());
    };
    events::shard_moved(
        connection,
        class,
        after.index,
        Detail::ShardMoved {
            reason,
            from: before.owner.map(|owner| owner.instance),
            to: owner.instance,
            before: before.generation,
            generation: after.generation,
        },
        now,
    )
}

// Why a shard whose owner can't keep it moves: it had none, its host or its
// host's worker is being emptied, or its host or worker is gone.
fn why_moved(shard: &Shard, leaving: &BTreeSet<InstanceId>, workers: &Workers) -> MoveReason {
    match shard.owner {
        None => MoveReason::Assign,
        Some(owner)
            if leaving.contains(&owner.instance)
                || workers.reach(owner.node) == Reach::Draining =>
        {
            MoveReason::Drain
        }
        Some(_) => MoveReason::Failover,
    }
}

fn renew(shard: &mut Shard, replicas: Vec<NodeId>, workers: &mut Workers) {
    if shard.previous.is_empty() && shard.generation > 0 && !same_set(&shard.replicas, &replicas) {
        shard.previous.clone_from(&shard.replicas);
    }

    workers.replace(&shard.replicas, &replicas);
    shard.replicas = replicas;
    shard.generation += 1;
    shard.waiting = None;
}

// Why a shard whose owner is gone can't move yet, if it can't.
fn blocked(shard: &Shard, workers: &Workers) -> Option<String> {
    if let Some(owner) = shard.owner {
        match workers.reach(owner.node) {
            Reach::Silent(ms) if ms < GONE_MS => {
                return Some(format!(
                    "the owner's worker {} has been out of contact for {ms} ms; its shards move after {GONE_MS} ms",
                    owner.node
                ));
            }
            _ => {}
        }
    }

    let holders = if shard.previous.is_empty() {
        &shard.replicas
    } else {
        &shard.previous
    };
    if !workers.quorum(holders) || !workers.quorum(&shard.replicas) {
        return Some(format!(
            "fewer than a majority of the workers that keep its storage ({}) are reachable",
            holders
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    None
}

// Keeps the replicas of each shard of an image class with storage whole: a
// lost or draining replica is replaced, and the shard's generation rises
// with each change. Its sandboxes, not an owner, write its objects.
fn assign_keyed(
    connection: &Connection,
    class: &DurableClass,
    workers: &mut Workers,
    now: UnixMillis,
) -> Result<()> {
    for mut shard in of_class(connection, class.id)? {
        let before = shard.clone();
        let replicas = workers.choose(None, &shard.replicas);
        if replicas.is_empty() || same_set(&replicas, &shard.replicas) {
            shard.waiting = None;
        } else if workers.quorum(&shard.replicas) && shard.previous.is_empty() {
            renew(&mut shard, replicas, workers);
            shard.moved_at = now;
        } else {
            shard.waiting = Some(if shard.previous.is_empty() {
                "fewer than a majority of the workers that keep its storage are reachable"
                    .to_owned()
            } else {
                "its first replica is still copying it to its new replicas".to_owned()
            });
        }

        if shard != before {
            save(connection, &shard)?;
        }
    }
    Ok(())
}

// Gives each shard of the class whose owner is gone the host with the fewest
// of the class's shards, keeps each owned shard's replicas whole, then moves
// shards from the hosts with the most to those with the fewest until their
// counts differ by at most one. A new owner or new replicas raise the
// generation; without a host, a shard has no owner and keeps its generation
// and replicas.
fn assign(
    connection: &Connection,
    class: &DurableClass,
    workers: &mut Workers,
    now: UnixMillis,
) -> Result<()> {
    let mut load: BTreeMap<Endpoint, usize> = hosts(connection, class.project, workers)?
        .into_iter()
        .map(|host| (host, 0))
        .collect();
    let leaving = leaving_hosts(connection, class.project)?;
    let mut shards = of_class(connection, class.id)?;
    for owner in shards.iter().filter_map(|shard| shard.owner) {
        if let Some(held) = load.get_mut(&owner) {
            *held += 1;
        }
    }

    for shard in &mut shards {
        let before = shard.clone();
        if let Some(owner) = shard.owner
            && load.contains_key(&owner)
        {
            keep_replicas(shard, owner, workers);
        } else {
            let next = load
                .iter()
                .min_by_key(|(host, held)| (**held, **host))
                .map(|(host, _)| *host);
            match next {
                Some(owner) => {
                    if let Some(reason) = blocked(shard, workers) {
                        shard.waiting = Some(reason);
                    } else {
                        let reason = why_moved(shard, &leaving, workers);
                        give(shard, owner, workers, now);
                        moved(connection, class, &before, shard, reason, now)?;
                        if let Some(held) = load.get_mut(&owner) {
                            *held += 1;
                        }
                    }
                }
                // A worker out of contact may still serve its shards until
                // its lease runs out; they stay its own until then.
                None if shard
                    .owner
                    .is_some_and(|owner| workers.within_lease(owner.node)) =>
                {
                    shard.waiting = blocked(shard, workers);
                }
                None => {
                    shard.owner = None;
                    shard.waiting = None;
                }
            }
        }

        if *shard != before {
            save(connection, shard)?;
        }
    }

    rebalance(connection, class, &mut shards, &mut load, workers, now)
}

// The owner stays; a lost or draining replica is replaced.
fn keep_replicas(shard: &mut Shard, owner: Endpoint, workers: &mut Workers) {
    let replicas = workers.choose(Some(owner.node), &shard.replicas);
    if !same_set(&replicas, &shard.replicas) && workers.quorum(&shard.replicas) {
        renew(shard, replicas, workers);
    } else {
        shard.waiting = None;
    }
}

// Moves shards from the hosts with the most to those with the fewest until
// their counts differ by at most one.
fn rebalance(
    connection: &Connection,
    class: &DurableClass,
    shards: &mut [Shard],
    load: &mut BTreeMap<Endpoint, usize>,
    workers: &mut Workers,
    now: UnixMillis,
) -> Result<()> {
    while let Some((index, to)) = rebalancing(shards, load, workers, now) {
        let shard = &mut shards[index];
        if let Some(from) = shard.owner
            && let Some(held) = load.get_mut(&from)
        {
            *held -= 1;
        }

        // The old owner may still be running a request on the shard. The new
        // generation fences it: the new owner's worker claims the generation
        // at a majority of the replicas before the new owner reads or writes,
        // and from then on no majority takes the old owner's commits.
        let before = shard.clone();
        give(shard, to, workers, now);
        moved(
            connection,
            class,
            &before,
            shard,
            MoveReason::Rebalance,
            now,
        )?;
        if let Some(held) = load.get_mut(&to) {
            *held += 1;
        }

        save(connection, shard)?;
    }
    Ok(())
}

// The next shard to move from a host with more shards to one with at least
// two fewer, by its position in `shards`, trying the hosts with the most and
// the fewest first. A shard that moved within `SETTLE_GRACE` stays, so that hosts
// coming and going don't move shards back and forth, and an object that left
// a host is out of its memory before the shard can come back. A shard still
// being copied to new replicas, or without a majority of them reachable,
// stays too.
fn rebalancing(
    shards: &[Shard],
    load: &BTreeMap<Endpoint, usize>,
    workers: &Workers,
    now: UnixMillis,
) -> Option<(usize, Endpoint)> {
    let mut hosts: Vec<(Endpoint, usize)> =
        load.iter().map(|(host, held)| (*host, *held)).collect();
    hosts.sort_by_key(|(host, held)| (*held, *host));
    for (donor, given) in hosts.iter().rev() {
        for (receiver, taken) in &hosts {
            if taken + 1 >= *given {
                break;
            }

            let movable = shards.iter().position(|shard| {
                shard.owner == Some(*donor)
                    && now.duration_since(shard.moved_at) >= SETTLE_GRACE
                    && shard.previous.is_empty()
                    && workers.quorum(&shard.replicas)
            });
            if let Some(index) = movable {
                return Some((index, *receiver));
            }
        }
    }
    None
}

impl ControllerStore {
    // Whether `node` runs an instance whose spec lists durable classes.
    pub fn calls_durables(&self, node: NodeId) -> Result<bool> {
        records::exists(&self.connection, NODE_CALLS, [node])
    }

    pub fn list_durable_shards(&self, target: &str) -> Result<Vec<Shard>> {
        let class: DurableClass =
            named::find_named(&self.connection, self.scope, Target::parse(target))?;
        if !class.spec.has_shards() {
            return Err(StoreError::unsupported(format!(
                "durable class {} has no storage and no shards",
                class.spec.name
            )));
        }
        of_class(&self.connection, class.id)
    }

    // The live script class `target`, the shard of `key`, and the host
    // attempt that owns it, if one does.
    pub fn durable_owner(&self, target: &str, key: &str) -> Result<(DurableClass, Shard)> {
        let class: DurableClass =
            named::find_named(&self.connection, self.scope, Target::parse(target))?;
        if class.state == ClassState::Removed || !class.spec.is_script() {
            return Err(StoreError::unsupported(format!(
                "durable class {} has no shards: it is removed or backed by an image",
                class.spec.name
            )));
        }

        DURABLE_KEY.validate(key)?;
        let index = shard_of(key, class.spec.shard_count());
        let shard =
            records::get(&self.connection, SHARD, params![class.id, index])?.ok_or_else(|| {
                StoreError::corrupt(format!(
                    "durable class {} lacks shard {index}",
                    class.spec.name
                ))
            })?;
        Ok((class, shard))
    }

    // Gives the shards of every script class an owner among the live script
    // hosts of its project and replicas on live workers, and moves those
    // whose owner's attempt ended or whose worker is gone; the shards of an
    // image class with storage get replicas only.
    pub fn assign_durable_shards(
        &mut self,
        now: UnixMillis,
        contacts: &[WorkerContact],
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workers = Workers::observe(&tx, contacts)?;
        let classes: Vec<DurableClass> = records::list(&tx, STORAGE_CLASSES, [])?;
        for class in &classes {
            match class.spec.fencing() {
                Fencing::Shard => assign(&tx, class, &mut workers, now)?,
                Fencing::Key => assign_keyed(&tx, class, &mut workers, now)?,
            }
        }

        tx.commit()?;
        Ok(())
    }

    // Takes word from worker `node` that it claimed these shards and copied
    // them to their replicas, so their routes no longer name the replicas
    // before.
    pub fn settle_durable_shards(&mut self, node: NodeId, settled: &[Settled]) -> Result<()> {
        if settled.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for report in settled {
            let Some(mut shard) =
                records::get::<Shard>(&tx, SHARD, params![report.class, report.shard])?
            else {
                continue;
            };
            let Some(class) = named::get_id::<DurableClass>(&tx, &report.class)? else {
                continue;
            };
            if shard.generation == report.generation
                && class.spec.fencing().keeper(shard.owner, &shard.replicas) == Some(node)
                && !shard.previous.is_empty()
            {
                shard.previous.clear();
                save(&tx, &shard)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    // Takes what worker `node` counted for durable shards: the requests to
    // its sandboxes and the commits it made durable, for the meters and the
    // metrics, the sizes of the shards it keeps and of its sandboxes'
    // databases. A report whose sequence number the worker already sent was
    // counted then.
    pub fn report_durable_shards(
        &mut self,
        node: NodeId,
        report: &ShardReport,
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if !metering::first(&tx, &format!("{node}/durables"), report.sequence, now)? {
            return Ok(());
        }

        let mut classes: BTreeMap<DurableClassId, Option<DurableClass>> = BTreeMap::new();
        let mut class = |id: DurableClassId| -> Result<Option<DurableClass>> {
            if let Some(class) = classes.get(&id) {
                return Ok(class.clone());
            }

            let found = named::get_id::<DurableClass>(&tx, &id)?
                .filter(|class| class.state != ClassState::Removed);
            classes.insert(id, found.clone());
            Ok(found)
        };
        let mut ledger = Ledger::open(&tx)?;
        for used in &report.shards {
            // A class removed since is not billed.
            let Some(class) = class(used.class)? else {
                continue;
            };
            let label = used.shard.to_string();
            let counted = counted(&tx, &class);
            counted.add(Counter::DurableRequests, &label, used.requests)?;
            counted.add(Counter::DurableCommits, &label, used.commits)?;
            if used.requests > 0 {
                ledger.add(
                    &owner(&class),
                    Meter::DurableRequests.into(),
                    now,
                    used.requests.saturating_mul(MILLI),
                )?;
            }

            // Only the worker that keeps the shard says what it holds.
            if let Some(bytes) = used.stored_bytes
                && let Some(mut shard) =
                    records::get::<Shard>(&tx, SHARD, params![used.class, used.shard])?
                && class.spec.fencing().keeper(shard.owner, &shard.replicas) == Some(node)
                && shard.stored_bytes != bytes
            {
                shard.stored_bytes = bytes;
                save(&tx, &shard)?;
            }
        }

        for timed in &report.commit_times {
            if let Some(class) = class(timed.class)? {
                counted(&tx, &class).add_times(Counter::DurableCommitTimes, &timed.times)?;
            }
        }

        ledger.write(&tx)?;
        durables::note_sizes(&tx, &report.keys)?;
        tx.commit()?;
        Ok(())
    }

    // Whether the instance owns a shard, which it hands over before it stops.
    pub fn instance_owns_durable_shards(&self, instance: InstanceId) -> Result<bool> {
        records::exists(&self.connection, INSTANCE_OWNS, [instance])
    }

    // Whether a script host on `node` owns a shard, which edges then reach.
    pub fn owns_durable_shards(&self, node: NodeId) -> Result<bool> {
        records::exists(&self.connection, NODE_OWNS, [node])
    }
}

// What host `attempt` of `project` reported its objects did: the requests
// that reached them, for the meter and the metrics, their resets, alarm
// runs, and open sockets, and an event for each reset it named.
pub(crate) fn report_objects(
    connection: &Connection,
    ledger: &mut Ledger,
    project: ProjectId,
    attempt: AttemptId,
    report: &MeterReport,
    now: UnixMillis,
) -> Result<()> {
    let class = |id: DurableClassId| -> Result<Option<DurableClass>> {
        Ok(named::get_id::<DurableClass>(connection, &id)?
            .filter(|class| class.project == project && class.state != ClassState::Removed))
    };
    for used in &report.objects {
        // A class removed since is not billed.
        let Some(class) = class(used.class)? else {
            continue;
        };
        let label = used.shard.to_string();
        let counted = counted(connection, &class);
        counted.add(Counter::DurableRequests, &label, used.requests)?;
        counted.add(Counter::DurableResets, &label, used.resets)?;
        counted.add(Counter::DurableAlarms, &label, used.alarms)?;
        counted.add(Counter::DurableFailedAlarms, &label, used.failed_alarms)?;
        if used.requests > 0 {
            ledger.add(
                &owner(&class),
                Meter::DurableRequests.into(),
                now,
                used.requests.saturating_mul(MILLI),
            )?;
        }
    }

    // Only the shard's owner says how many sockets its objects hold.
    for open in &report.sockets {
        if let Some(mut shard) =
            records::get::<Shard>(connection, SHARD, params![open.class, open.shard])?
            && shard.owner.is_some_and(|owner| owner.attempt == attempt)
            && shard.sockets != open.open
        {
            shard.sockets = open.open;
            save(connection, &shard)?;
        }
    }

    for reset in &report.resets {
        if let Some(class) = class(reset.class)? {
            events::object_reset(
                connection,
                &class,
                &reset.key,
                reset.reason.clone(),
                reset.at,
            )?;
        }
    }
    Ok(())
}

// A durable class's share of the metrics' counters.
pub(crate) fn counted<'a>(connection: &'a Connection, class: &DurableClass) -> Counted<'a> {
    Counted {
        connection,
        project: class.project,
        object: class.id.to_string(),
    }
}

// Who a durable class's usage belongs to.
pub(crate) fn owner(class: &DurableClass) -> Owner {
    Owner::new(
        class.project,
        "durable_class",
        class.id,
        &class.spec.name,
        &Labels::default(),
    )
}

// The routes of the shards that `node` owns or keeps; marked as only for
// calling, those of every other shard of the script classes of projects that
// have a script host on `node` or an instance that may call durables, and
// those of the shards of the sandboxes that run there; the classes whose
// storage workers delete; and the sandboxes that run there.
pub(crate) fn durable_routes(
    connection: &Connection,
    node: NodeId,
) -> Result<(Vec<DurableRoute>, Vec<DurableClassId>, Vec<Seat>)> {
    let classes: BTreeMap<DurableClassId, DurableClass> =
        records::list::<DurableClass>(connection, STORAGE_CLASSES, [])?
            .into_iter()
            .map(|class| (class.id, class))
            .collect();
    let mut full: BTreeMap<ProjectId, bool> = BTreeMap::new();
    for class in classes.values() {
        if let Entry::Vacant(entry) = full.entry(class.project) {
            entry.insert(storage_full(connection, class.project)?);
        }
    }

    let route = |shard: Shard, call_only: bool| {
        let class = classes.get(&shard.class)?;
        Some(DurableRoute {
            class: shard.class,
            project: class.project,
            shard: shard.index,
            shards: class.spec.shard_count(),
            generation: shard.generation,
            owner: shard.owner,
            replicas: shard.replicas,
            previous: shard.previous,
            storage_mib: class
                .spec
                .storage_limit_mib()
                .unwrap_or(DEFAULT_STORAGE_MIB),
            call_only,
            fencing: class.spec.fencing(),
            storage_full: full.get(&class.project).copied().unwrap_or_default(),
        })
    };
    let mut routes: BTreeMap<(DurableClassId, u16), DurableRoute> =
        records::list::<Shard>(connection, NODE_SHARDS, [node])?
            .into_iter()
            .filter_map(|shard| route(shard, false))
            .map(|route| ((route.class, route.shard), route))
            .collect();
    let mut projects: Vec<ProjectId> = records::values(connection, NODE_HOST_PROJECTS, [node])?;
    projects.extend(records::values::<ProjectId>(
        connection,
        NODE_CALLER_PROJECTS,
        [node],
    )?);
    for class in classes
        .values()
        .filter(|class| class.spec.is_script() && projects.contains(&class.project))
    {
        for shard in of_class(connection, class.id)? {
            if let Some(route) = route(shard, true) {
                routes.entry((route.class, route.shard)).or_insert(route);
            }
        }
    }

    let seats = durables::seats(connection, node)?;
    for seat in &seats {
        let Some(index) = seat.shard else {
            continue;
        };
        if let Some(shard) = records::get::<Shard>(connection, SHARD, params![seat.class, index])?
            && let Some(route) = route(shard, true)
        {
            routes.entry((route.class, route.shard)).or_insert(route);
        }
    }

    let removed = records::values(connection, REMOVED_STORAGE_CLASSES, [])?;
    Ok((routes.into_values().collect(), removed, seats))
}

// The class's shards as an edge routes to them: their generations and
// owners, by index.
pub(crate) fn shard_routes(
    connection: &Connection,
    class: DurableClassId,
) -> Result<Vec<ShardRoute>> {
    Ok(of_class(connection, class)?
        .into_iter()
        .map(|shard| ShardRoute {
            generation: shard.generation,
            owner: shard.owner,
        })
        .collect())
}

// What the durables of the projects in `scope` store, as the workers that
// keep their shards last reported.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    let bytes: Option<u64> = records::value(connection, STORED, [scope.glob()])?;
    Ok(bytes.unwrap_or_default().div_ceil(MIB))
}

// Whether the durables of the project, or of the subtree of a level above
// it, hold as much as that level's `durable_mib` quota, so commits that
// would grow an object are refused. Workers report sizes about every 30
// seconds, so a project can go over by what it writes in that time.
fn storage_full(connection: &Connection, project: ProjectId) -> Result<bool> {
    let terms = projects::terms(connection, project)?;
    for (level, at) in terms.levels.iter().enumerate() {
        if let Some(bound) = terms.level_limit(level, Limit::DurableMib)
            && stored_mib(connection, Scope::Subtree(at.project))? >= bound.value
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// Every live class with storage and what its shards hold, for the meter.
pub(crate) fn class_sizes(connection: &Connection) -> Result<Vec<(DurableClass, u64)>> {
    let mut sizes = Vec::new();
    for class in records::list::<DurableClass>(connection, STORAGE_CLASSES, [])? {
        let bytes = of_class(connection, class.id)?
            .iter()
            .map(|shard| shard.stored_bytes)
            .sum();
        sizes.push((class, bytes));
    }
    Ok(sizes)
}

pub(crate) fn storage_class_exists(connection: &Connection) -> Result<bool> {
    records::exists(connection, STORAGE_CLASS_EXISTS, [])
}

// The project's script classes, with the shards that `attempt` owns.
pub(crate) fn host_classes(
    connection: &Connection,
    project: ProjectId,
    attempt: AttemptId,
) -> Result<Vec<HostClass>> {
    let classes: Vec<DurableClass> = records::list(connection, PROJECT_SCRIPT_CLASSES, [project])?;
    let limits = projects::terms(connection, project)?.durable_limits();
    classes
        .into_iter()
        .map(|class| {
            let owned: Vec<Shard> = records::list(connection, OWNED, params![class.id, attempt])?;
            let Backing::Script { script, export } = class.spec.backing()? else {
                return Err(StoreError::corrupt(format!(
                    "script class {} is stored with an image",
                    class.spec.name
                )));
            };
            Ok(HostClass {
                id: class.id,
                name: class.spec.name.clone(),
                script: script.clone(),
                export: export.to_owned(),
                shards: class.spec.shard_count(),
                storage_mib: class
                    .spec
                    .storage_limit_mib()
                    .unwrap_or(DEFAULT_STORAGE_MIB),
                idle_ms: class.spec.idle_ms(),
                limits,
                owned: owned
                    .into_iter()
                    .map(|shard| OwnedShard {
                        index: shard.index,
                        generation: shard.generation,
                    })
                    .collect(),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests;
