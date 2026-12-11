use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DurableClassId, Instance, ProjectId,
    durable::{Backing, DEFAULT_STORAGE_MIB, DurableClass, Shard},
    private_network::Endpoint,
    script::{HostClass, OwnedShard},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{controller::ControllerStore, named};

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
// of the class's shards. A new owner raises the generation; without a host,
// a shard has no owner and keeps its generation and replicas.
fn assign(connection: &Connection, class: &DurableClass, now: UnixMillis) -> Result<()> {
    let mut load: BTreeMap<Endpoint, usize> = hosts(connection, class.project)?
        .into_iter()
        .map(|host| (host, 0))
        .collect();
    let shards: Vec<Shard> = records::list(connection, SHARDS, [class.id])?;
    for owner in shards.iter().filter_map(|shard| shard.owner) {
        if let Some(held) = load.get_mut(&owner) {
            *held += 1;
        }
    }

    for mut shard in shards {
        if shard.owner.is_some_and(|owner| load.contains_key(&owner)) {
            continue;
        }

        let next = load
            .iter()
            .min_by_key(|(host, held)| (**held, **host))
            .map(|(host, _)| *host);
        match next {
            Some(owner) => {
                shard.owner = Some(owner);
                shard.generation += 1;
                shard.replicas = vec![owner.node];
                shard.moved_at = now;
                if let Some(held) = load.get_mut(&owner) {
                    *held += 1;
                }
            }
            None if shard.owner.is_some() => shard.owner = None,
            None => continue,
        }
        save(connection, &shard)?;
    }
    Ok(())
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
