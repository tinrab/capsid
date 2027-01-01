mod restoring;

use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::Duration,
};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DURABLE_KEY, DurableClassId, InstanceId, NodeId, ProjectId,
    cluster::Labels,
    durable::{
        Backing, ClassState, DEFAULT_STORAGE_MIB, DurableClass, FAILOVER_MARGIN_MS, MoveReason,
        OWNER_LEASE_MS, SHARD_REPLICAS, Settled, Shard, ShardReport, shard_of,
    },
    edge::ShardRoute,
    event::Detail,
    failure::LostShards,
    private_network::{DurableRoute, Endpoint, Fencing, Seat},
    project::Limit,
    script::{HostClass, MeterReport, OwnedShard},
    time::UnixMillis,
    usage::{MILLI, Meter},
    workload::UpdatePhase,
};
use capsid_placement::replicas::{self, same_set};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, WorkerContact, durables, events, failure, instances,
        measures::{Counted, Counter},
        metering::{self, Ledger, Owner},
        projects::{self, quota},
        reach::{self, Patience, Reach, Remains, Workers, list},
        scripts::{LIST_NODE_HOST_PROJECTS, get_project_host, list_host_instances},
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

const PATIENCE: Patience = Patience {
    gone_ms: GONE_MS,
    leased: true,
};

const INSERT_SHARD: &str =
    "INSERT INTO durable_shards (class, number, generation, record) VALUES (?1, ?2, ?3, ?4)";

const UPDATE_SHARD: &str =
    "UPDATE durable_shards SET generation = ?3, record = ?4 WHERE class = ?1 AND number = ?2";

const LIST_SHARDS: &str = "SELECT record FROM durable_shards WHERE class = ?1 ORDER BY number";

const LIST_SHARDS_OF_ATTEMPT: &str = "
    SELECT record FROM durable_shards
    WHERE class = ?1 AND json_extract(record, '$.owner.attempt') = ?2
    ORDER BY number";

const DELETE_SHARDS: &str = "DELETE FROM durable_shards WHERE class = ?1";

// Every live class with storage, in every project: each script class, and
// each image class with `storage_mib`.
const LIST_STORAGE_CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE state <> 'removed'
        AND (json_extract(record, '$.spec.script') IS NOT NULL
            OR json_extract(record, '$.spec.storage_mib') IS NOT NULL)
    ORDER BY rowid";

const LIST_SCRIPT_CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.spec.script') IS NOT NULL
    ORDER BY name";

// The shards a node owns or keeps a replica of.
const LIST_SHARDS_ON_WORKER: &str = "
    SELECT record FROM durable_shards
    WHERE json_extract(record, '$.owner.node') = ?1
        OR EXISTS (SELECT 1 FROM json_each(record, '$.replicas') WHERE value = ?1)
        OR EXISTS (SELECT 1 FROM json_each(record, '$.previous') WHERE value = ?1)
    ORDER BY class, number";

const LIST_ALL_SHARDS: &str = "SELECT record FROM durable_shards ORDER BY class, number";

// What the shards of the live classes of the projects in a scope hold.
const STORED_BYTES: &str = concat!(
    "SELECT COALESCE(SUM(json_extract(s.record, '$.stored_bytes')), 0) FROM durable_shards s
    JOIN durable_classes c ON c.id = s.class
    WHERE c.state <> 'removed' AND (",
    in_scope!("c.project", "?1"),
    ")"
);

const SHARD_BY_NUMBER: &str = "SELECT record FROM durable_shards WHERE class = ?1 AND number = ?2";

const INSTANCE_OWNS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durable_shards WHERE json_extract(record, '$.owner.instance') = ?1)";

const NODE_OWNS: &str = "
    SELECT EXISTS(SELECT 1 FROM durable_shards WHERE json_extract(record, '$.owner.node') = ?1)";

// Removed classes with storage stay until the reaper deletes them, which is
// how long workers are told to delete their storage.
const LIST_REMOVED_STORAGE_CLASSES: &str = "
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

// The projects with an instance on a worker that may call durables.
const LIST_CALLER_PROJECTS: &str = "
    SELECT DISTINCT project FROM instances
    WHERE state <> 'removed' AND json_extract(record, '$.worker') = ?1
        AND json_array_length(record, '$.spec.durables') > 0";

// The workers with an instance that binds a class of its project by name, or
// with a script host of the project while one of its scripts does.
const LIST_WORKERS_BINDING_CLASS: &str = "
    SELECT json_extract(i.record, '$.worker')
    FROM instances i, json_each(i.record, '$.spec.durables') b
    WHERE i.project = ?1 AND b.value = ?2 AND i.state <> 'removed'
        AND json_extract(i.record, '$.worker') IS NOT NULL
    UNION
    SELECT json_extract(i.record, '$.worker')
    FROM instances i
    JOIN scripts s ON s.project = i.project AND s.state <> 'removed'
    JOIN script_versions v ON v.script = s.id,
    json_each(v.record, '$.spec.durables') b
    WHERE i.project = ?1 AND b.value = ?2 AND i.state <> 'removed'
        AND json_extract(i.record, '$.script_host') = 1
        AND json_extract(i.record, '$.worker') IS NOT NULL
    ORDER BY 1";

pub(crate) fn of_class(connection: &Connection, class: DurableClassId) -> Result<Vec<Shard>> {
    records::list(connection, LIST_SHARDS, [class])
}

fn kept_of(connection: &Connection, class: DurableClassId) -> Result<Vec<Shard>> {
    let mut shards = of_class(connection, class)?;
    shards.retain(|shard| !shard.lost);
    Ok(shards)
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
            lost: false,
            restoring: false,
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

// Drops a forgotten worker from every shard's replicas. With one of three
// gone, the rest still holds every acknowledged commit. A shard that it was the
// last to keep is lost.
pub(crate) fn forget(connection: &Connection, node: NodeId, now: UnixMillis) -> Result<()> {
    for mut shard in records::list::<Shard>(connection, LIST_SHARDS_ON_WORKER, [node])? {
        let before = shard.clone();
        let remains = reach::forget(&mut shard.replicas, &mut shard.previous, node);
        if remains == Remains::Nothing {
            shard.lost = true;
            shard.restoring = false;
            shard.owner = None;
            shard.replicas.clear();
            shard.waiting = None;
        }

        if shard != before {
            update(connection, &shard)?;
        }

        if remains != Remains::Enough {
            let class: DurableClass = named::find_id(connection, &shard.class)?;
            events::shard_forgotten(connection, &class, shard.index, remains, now)?;
        }
    }
    Ok(())
}

// The shards that would lose their last replica or their majority with this
// worker, by class.
pub(crate) fn at_risk(connection: &Connection, node: NodeId) -> Result<Vec<LostShards>> {
    let mut classes: BTreeMap<DurableClassId, LostShards> = BTreeMap::new();
    for shard in records::list::<Shard>(connection, LIST_SHARDS_ON_WORKER, [node])? {
        let remains = reach::remains(&shard.replicas, &shard.previous, node);
        if remains == Remains::Enough {
            continue;
        }

        let shards = match classes.entry(shard.class) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let class: DurableClass = named::find_id(connection, &shard.class)?;
                entry.insert(LostShards {
                    class: class.spec.name,
                    lost: 0,
                    weakened: 0,
                })
            }
        };
        if remains == Remains::Nothing {
            shards.lost += 1;
        } else {
            shards.weakened += 1;
        }
    }
    Ok(classes.into_values().collect())
}

pub(crate) fn delete(connection: &Connection, class: DurableClassId) -> Result<()> {
    records::execute(connection, DELETE_SHARDS, [class])?;
    Ok(())
}

fn update(connection: &Connection, shard: &Shard) -> Result<()> {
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

// The workers, with the replicas that each keeps of every shard.
fn observe(connection: &Connection, contacts: &[WorkerContact]) -> Result<Workers> {
    let shards: Vec<Shard> = records::list(connection, LIST_ALL_SHARDS, [])?;
    Workers::observe(
        connection,
        contacts,
        PATIENCE,
        shards.into_iter().flat_map(|shard| shard.replicas),
    )
}

// The owner's worker if the shard has an owner, then the replicas it had that
// are not gone or draining, then the live workers that keep the fewest
// replicas, up to `SHARD_REPLICAS`; draining replicas stay only while nothing
// replaces them. Without an owner, the first replica keeps the shard, and
// stays first while it lives.
fn choose(workers: &Workers, owner: Option<NodeId>, current: &[NodeId]) -> Vec<NodeId> {
    let kept = current
        .iter()
        .copied()
        .filter(|node| matches!(workers.reach(*node), Reach::Live | Reach::Silent(_)));
    let keep: Vec<NodeId> = owner.into_iter().chain(kept).collect();
    let mut chosen = replicas::choose(&keep, workers.candidates(), None, SHARD_REPLICAS);
    for node in current {
        if chosen.len() < SHARD_REPLICAS && workers.draining(*node) && !chosen.contains(node) {
            chosen.push(*node);
        }
    }
    chosen
}

// The project's script hosts that may own shards, each as its current
// attempt: they serve, run on live workers, and are not being replaced.
fn hosts(connection: &Connection, project: ProjectId, workers: &Workers) -> Result<Vec<Endpoint>> {
    let leaving = leaving_hosts(connection, project)?;
    let instances = list_host_instances(connection, project)?;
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
    let Some(workload) = get_project_host(connection, project)? else {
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

        for launch in replica.retirement_launches() {
            if let Some(instance) = instances::get_created(connection, launch.run)? {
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
    let replicas = choose(workers, Some(owner.node), &shard.replicas);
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
        Some(owner) if leaving.contains(&owner.instance) || workers.draining(owner.node) => {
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
    if let Some(owner) = shard.owner
        && let Some(ms) = workers.silent_ms(owner.node)
    {
        return Some(format!(
            "the owner's worker {} has been out of contact for {ms} ms; its shards move after {GONE_MS} ms",
            owner.node
        ));
    }

    let holders = if shard.previous.is_empty() {
        &shard.replicas
    } else {
        &shard.previous
    };
    if !workers.quorum(holders) || !workers.quorum(&shard.replicas) {
        return Some(format!(
            "fewer than a majority of the workers that keep its storage ({}) are reachable",
            list(holders)
        ));
    }
    None
}

// Gives each lost shard that a backup brings back one live worker, which the
// other replicas copy it from once it has all of it.
fn place_restoring(
    connection: &Connection,
    class: &DurableClass,
    workers: &mut Workers,
    now: UnixMillis,
) -> Result<()> {
    for mut shard in of_class(connection, class.id)? {
        let placed = shard.replicas.iter().any(|node| workers.live(*node));
        if !shard.restoring || placed {
            continue;
        }

        let Some(node) = choose(workers, None, &[]).first().copied() else {
            continue;
        };
        workers.replace(&shard.replicas, &[node]);
        shard.replicas = vec![node];
        shard.generation += 1;
        shard.moved_at = now;
        update(connection, &shard)?;
    }
    Ok(())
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
    for mut shard in kept_of(connection, class.id)? {
        let before = shard.clone();
        let replicas = choose(workers, None, &shard.replicas);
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
            update(connection, &shard)?;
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
    let mut shards = kept_of(connection, class.id)?;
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
                    .is_some_and(|owner| workers.silent_ms(owner.node).is_some()) =>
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
            update(connection, shard)?;
        }
    }

    rebalance(connection, class, &mut shards, &mut load, workers, now)
}

// The owner stays; a lost or draining replica is replaced.
fn keep_replicas(shard: &mut Shard, owner: Endpoint, workers: &mut Workers) {
    let replicas = choose(workers, Some(owner.node), &shard.replicas);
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

        update(connection, shard)?;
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
    pub fn list_durable_shards(
        &self,
        target: impl Into<Target<DurableClassId>>,
    ) -> Result<Vec<Shard>> {
        let tx = self.connection.snapshot()?;
        let class: DurableClass = named::find_named(&tx, self.scope, target)?;
        if !class.spec.has_shards() {
            return Err(StoreError::unsupported(format!(
                "durable class {} has no storage and no shards",
                class.spec.name
            )));
        }
        of_class(&tx, class.id)
    }

    // The live script class `target`, the shard of `key`, and the host
    // attempt that owns it, if one does.
    pub fn find_durable_shard(
        &self,
        target: impl Into<Target<DurableClassId>>,
        key: &str,
    ) -> Result<(DurableClass, Shard)> {
        let tx = self.connection.snapshot()?;
        let class: DurableClass = named::find_named(&tx, self.scope, target)?;
        if class.state == ClassState::Removed || !class.spec.is_script() {
            return Err(StoreError::unsupported(format!(
                "durable class {} has no shards: it is removed or backed by an image",
                class.spec.name
            )));
        }

        DURABLE_KEY.validate(key)?;
        let index = shard_of(key, class.spec.shard_count());
        let shard =
            records::get(&tx, SHARD_BY_NUMBER, params![class.id, index])?.ok_or_else(|| {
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
        let mut workers = observe(&tx, contacts)?;
        let classes: Vec<DurableClass> = records::list(&tx, LIST_STORAGE_CLASSES, [])?;
        for class in &classes {
            place_restoring(&tx, class, &mut workers, now)?;
            match class.spec.fencing() {
                Fencing::Shard => assign(&tx, class, &mut workers, now)?,
                Fencing::Key => assign_keyed(&tx, class, &mut workers, now)?,
            }
        }

        tx.commit()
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
                records::get::<Shard>(&tx, SHARD_BY_NUMBER, params![report.class, report.shard])?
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
                update(&tx, &shard)?;
            }
        }

        tx.commit()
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
                    records::get::<Shard>(&tx, SHARD_BY_NUMBER, params![used.class, used.shard])?
                && class.spec.fencing().keeper(shard.owner, &shard.replicas) == Some(node)
                && shard.stored_bytes != bytes
            {
                shard.stored_bytes = bytes;
                update(&tx, &shard)?;
            }
        }

        for timed in &report.commit_times {
            if let Some(class) = class(timed.class)? {
                counted(&tx, &class).add_times(Counter::DurableCommitTimes, &timed.times)?;
            }
        }

        ledger.write(&tx)?;
        durables::note_sizes(&tx, &report.keys, now)?;
        tx.commit()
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
            records::get::<Shard>(connection, SHARD_BY_NUMBER, params![open.class, open.shard])?
            && shard.owner.is_some_and(|owner| owner.attempt == attempt)
            && shard.sockets != open.open
        {
            shard.sockets = open.open;
            update(connection, &shard)?;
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

// What a worker's route table says about durables.
pub(crate) struct NodeRoutes {
    // The shards that the worker owns or keeps, and marked as only for calling,
    // every other shard of the script classes of projects that have a script
    // host there or an instance that may call durables, and the shards of the
    // sandboxes that run there.
    pub(crate) routes: Vec<DurableRoute>,

    // The classes whose storage workers delete.
    pub(crate) removed: Vec<DurableClassId>,

    // The sandboxes that run there.
    pub(crate) seats: Vec<Seat>,
}

// The workers from which the durables of `class` take calls. The API and the
// edges reach them in other ways.
pub(crate) fn clients(connection: &Connection, class: &DurableClass) -> Result<Vec<NodeId>> {
    records::values(
        connection,
        LIST_WORKERS_BINDING_CLASS,
        params![class.project, class.spec.name],
    )
}

pub(crate) fn durable_routes(connection: &Connection, node: NodeId) -> Result<NodeRoutes> {
    let classes: BTreeMap<DurableClassId, DurableClass> =
        records::list::<DurableClass>(connection, LIST_STORAGE_CLASSES, [])?
            .into_iter()
            .map(|class| (class.id, class))
            .collect();
    let mut full: BTreeMap<ProjectId, bool> = BTreeMap::new();
    for class in classes.values() {
        if let Entry::Vacant(entry) = full.entry(class.project) {
            entry.insert(quota::storage_full(
                connection,
                class.project,
                Limit::DurableMib,
                stored_mib,
            )?);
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
            lost: shard.lost,
            clients: Vec::new(),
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
        records::list::<Shard>(connection, LIST_SHARDS_ON_WORKER, [node])?
            .into_iter()
            .filter_map(|shard| route(shard, false))
            .map(|route| ((route.class, route.shard), route))
            .collect();
    for route in routes
        .values_mut()
        .filter(|route| route.owner.is_some_and(|owner| owner.node == node))
    {
        if let Some(class) = classes.get(&route.class) {
            route.clients = clients(connection, class)?;
        }
    }

    let mut projects: Vec<ProjectId> =
        records::values(connection, LIST_NODE_HOST_PROJECTS, [node])?;
    projects.extend(records::values::<ProjectId>(
        connection,
        LIST_CALLER_PROJECTS,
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
        if let Some(shard) =
            records::get::<Shard>(connection, SHARD_BY_NUMBER, params![seat.class, index])?
            && let Some(route) = route(shard, true)
        {
            routes.entry((route.class, route.shard)).or_insert(route);
        }
    }

    Ok(NodeRoutes {
        routes: routes.into_values().collect(),
        removed: records::values(connection, LIST_REMOVED_STORAGE_CLASSES, [])?,
        seats,
    })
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

// What the durables of the projects in `scope` store. Workers report sizes
// about every 30 seconds, so a project can go over its quota by what it writes
// in that time.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    quota::stored_mib(connection, STORED_BYTES, scope)
}

// Every live class with storage and what its shards hold, for the meter.
pub(crate) fn class_sizes(connection: &Connection) -> Result<Vec<(DurableClass, u64)>> {
    let mut sizes = Vec::new();
    for class in records::list::<DurableClass>(connection, LIST_STORAGE_CLASSES, [])? {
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
    let classes: Vec<DurableClass> = records::list(connection, LIST_SCRIPT_CLASSES, [project])?;
    let limits = projects::terms(connection, project)?.durable_limits();
    classes
        .into_iter()
        .map(|class| {
            let owned: Vec<Shard> = records::list(
                connection,
                LIST_SHARDS_OF_ATTEMPT,
                params![class.id, attempt],
            )?;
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
