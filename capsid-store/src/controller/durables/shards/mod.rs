use std::{collections::BTreeMap, time::Duration};

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DURABLE_KEY, DurableClassId, Instance, NodeId, ProjectId,
    durable::{Backing, ClassState, DEFAULT_STORAGE_MIB, DurableClass, Shard, shard_of},
    edge::ShardRoute,
    private_network::{DurableRoute, Endpoint},
    script::{HostClass, OwnedShard},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{controller::ControllerStore, named};

// How long a shard stays with a new owner before it may move again to even
// out the hosts' shares.
const SETTLE: Duration = Duration::from_secs(30);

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

// Every live script class, in every project.
const SCRIPT_CLASSES: &str = "
    SELECT record FROM durable_classes
    WHERE state <> 'removed' AND json_extract(record, '$.spec.script') IS NOT NULL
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
    ORDER BY class, idx";

const NODE_OWNS: &str = "
    SELECT EXISTS(SELECT 1 FROM durable_shards WHERE json_extract(record, '$.owner.node') = ?1)";

// The projects of the script hosts on a node.
const NODE_SCRIPT_PROJECTS: &str = "
    SELECT DISTINCT project FROM instances
    WHERE state <> 'removed' AND json_extract(record, '$.spec.script_host') = 1
        AND json_extract(record, '$.worker') = ?1";

// Removed script classes stay until the reaper deletes them, which is how
// long workers are told to delete their storage.
const REMOVED_SCRIPT_CLASSES: &str = "
    SELECT id FROM durable_classes
    WHERE state = 'removed' AND json_extract(record, '$.spec.script') IS NOT NULL
    ORDER BY rowid";

const SCRIPT_CLASS_EXISTS: &str = "
    SELECT EXISTS(
        SELECT 1 FROM durable_classes
        WHERE state <> 'removed' AND json_extract(record, '$.spec.script') IS NOT NULL)";

const SCRIPT_HOSTS: &str = "
    SELECT record FROM instances
    WHERE project = ?1 AND state <> 'removed' AND json_extract(record, '$.spec.script_host') = 1
    ORDER BY id";

// The shards of a new script class, without owners.
pub(crate) fn create(connection: &Connection, class: &DurableClass, now: UnixMillis) -> Result<()> {
    for index in 0..class.spec.shard_count() {
        let shard = Shard {
            class: class.id,
            index,
            generation: 0,
            owner: None,
            replicas: Vec::new(),
            moved_at: now,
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

// The project's script hosts that serve now, each as its current attempt.
fn hosts(connection: &Connection, project: ProjectId) -> Result<Vec<Endpoint>> {
    let instances: Vec<Instance> = records::list(connection, SCRIPT_HOSTS, [project])?;
    Ok(instances
        .into_iter()
        .filter(Instance::serves_traffic)
        .map(|instance| Endpoint {
            instance: instance.id,
            attempt: instance.attempt,
            node: instance.worker,
        })
        .collect())
}

// Gives each shard of the class whose owner is gone the host with the fewest
// of the class's shards, then moves shards from the hosts with the most to
// those with the fewest until their counts differ by at most one. A new owner
// raises the generation; without a host, a shard has no owner and keeps its
// generation and replicas.
fn assign(connection: &Connection, class: &DurableClass, now: UnixMillis) -> Result<()> {
    let mut load: BTreeMap<Endpoint, usize> = hosts(connection, class.project)?
        .into_iter()
        .map(|host| (host, 0))
        .collect();
    let mut shards: Vec<Shard> = records::list(connection, SHARDS, [class.id])?;
    for owner in shards.iter().filter_map(|shard| shard.owner) {
        if let Some(held) = load.get_mut(&owner) {
            *held += 1;
        }
    }

    for shard in &mut shards {
        if shard.owner.is_some_and(|owner| load.contains_key(&owner)) {
            continue;
        }

        let next = load
            .iter()
            .min_by_key(|(host, held)| (**held, **host))
            .map(|(host, _)| *host);
        match next {
            Some(owner) => {
                give(shard, owner, now);
                if let Some(held) = load.get_mut(&owner) {
                    *held += 1;
                }
            }
            None if shard.owner.is_some() => shard.owner = None,
            None => continue,
        }

        save(connection, shard)?;
    }

    while let Some((index, to)) = rebalancing(&shards, &load, now) {
        let shard = &mut shards[index];
        if let Some(from) = shard.owner
            && let Some(held) = load.get_mut(&from)
        {
            *held -= 1;
        }

        // The old owner may still be running a request on the shard. The new
        // generation fences it: its worker refuses the old owner's commits
        // and reads once its routes carry the new generation, which they must
        // before the new owner's first read, and that read raises the
        // generation the shard's storage accepts.
        give(shard, to, now);
        if let Some(held) = load.get_mut(&to) {
            *held += 1;
        }

        save(connection, shard)?;
    }
    Ok(())
}

fn give(shard: &mut Shard, owner: Endpoint, now: UnixMillis) {
    shard.owner = Some(owner);
    shard.generation += 1;
    shard.replicas = vec![owner.node];
    shard.moved_at = now;
}

// The next shard to move from a host with more shards to one with at least
// two fewer, by its position in `shards`, trying the hosts with the most and
// the fewest first. A shard that moved within `SETTLE` stays, so that hosts
// coming and going don't move shards back and forth, and an object that left
// a host is out of its memory before the shard can come back. Until replicas
// copy storage between workers, a shard moves only to a host on a worker
// that keeps its storage.
fn rebalancing(
    shards: &[Shard],
    load: &BTreeMap<Endpoint, usize>,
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
                    && now.duration_since(shard.moved_at) >= SETTLE
                    && shard.replicas.contains(&receiver.node)
            });
            if let Some(index) = movable {
                return Some((index, *receiver));
            }
        }
    }
    None
}

impl ControllerStore {
    pub fn list_durable_shards(&self, target: &str) -> Result<Vec<Shard>> {
        let class: DurableClass =
            named::find_named(&self.connection, self.scope, Target::parse(target))?;
        if !class.spec.is_script() {
            return Err(StoreError::unsupported(format!(
                "durable class {} is backed by an image and has no shards",
                class.spec.name
            )));
        }
        records::list(&self.connection, SHARDS, [class.id])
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
        let shard = records::list::<Shard>(&self.connection, SHARDS, [class.id])?
            .into_iter()
            .find(|shard| shard.index == index)
            .ok_or_else(|| {
                StoreError::corrupt(format!(
                    "durable class {} lacks shard {index}",
                    class.spec.name
                ))
            })?;
        Ok((class, shard))
    }

    // Gives the shards of every script class an owner among the live script
    // hosts of its project, and moves those whose owner's attempt ended.
    pub fn assign_durable_shards(&mut self, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let classes: Vec<DurableClass> = records::list(&tx, SCRIPT_CLASSES, [])?;
        for class in &classes {
            assign(&tx, class, now)?;
        }

        tx.commit()?;
        Ok(())
    }
}

// The routes of the shards that `node` owns or keeps, those of every other
// shard of the script classes whose projects have a script host on `node`,
// marked as only for calling, and the script classes whose storage workers
// delete.
pub(crate) fn durable_routes(
    connection: &Connection,
    node: NodeId,
) -> Result<(Vec<DurableRoute>, Vec<DurableClassId>)> {
    let classes: BTreeMap<DurableClassId, DurableClass> =
        records::list::<DurableClass>(connection, SCRIPT_CLASSES, [])?
            .into_iter()
            .map(|class| (class.id, class))
            .collect();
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
            storage_mib: class
                .spec
                .storage_limit_mib()
                .unwrap_or(DEFAULT_STORAGE_MIB),
            call_only,
        })
    };
    let mut routes: BTreeMap<(DurableClassId, u16), DurableRoute> =
        records::list::<Shard>(connection, NODE_SHARDS, [node])?
            .into_iter()
            .filter_map(|shard| route(shard, false))
            .map(|route| ((route.class, route.shard), route))
            .collect();
    let projects: Vec<ProjectId> = records::values(connection, NODE_SCRIPT_PROJECTS, [node])?;
    for class in classes
        .values()
        .filter(|class| projects.contains(&class.project))
    {
        for shard in records::list::<Shard>(connection, SHARDS, [class.id])? {
            if let Some(route) = route(shard, true) {
                routes.entry((route.class, route.shard)).or_insert(route);
            }
        }
    }

    let removed = records::values(connection, REMOVED_SCRIPT_CLASSES, [])?;
    Ok((routes.into_values().collect(), removed))
}

// The class's shards as an edge routes to them: their generations and
// owners, by index.
pub(crate) fn shard_routes(
    connection: &Connection,
    class: DurableClassId,
) -> Result<Vec<ShardRoute>> {
    Ok(records::list::<Shard>(connection, SHARDS, [class])?
        .into_iter()
        .map(|shard| ShardRoute {
            generation: shard.generation,
            owner: shard.owner,
        })
        .collect())
}

impl ControllerStore {
    // Whether a script host on `node` owns a shard, which edges then reach.
    pub fn owns_durable_shards(&self, node: NodeId) -> Result<bool> {
        records::exists(&self.connection, NODE_OWNS, [node])
    }
}

pub(crate) fn script_class_exists(connection: &Connection) -> Result<bool> {
    records::exists(connection, SCRIPT_CLASS_EXISTS, [])
}

// The project's script classes, with the shards that `attempt` owns.
pub(crate) fn host_classes(
    connection: &Connection,
    project: ProjectId,
    attempt: AttemptId,
) -> Result<Vec<HostClass>> {
    let classes: Vec<DurableClass> = records::list(connection, PROJECT_SCRIPT_CLASSES, [project])?;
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
