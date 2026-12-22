use std::collections::BTreeMap;

use capsid_database::{Result, records, sql::Transactions as _};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, ObservedState, Runtime,
    gpu::{Gpu, Kind, Request},
    time::UnixMillis,
    worker::CleanupState,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{WorkerJournal, execution, get_attempt};

const LIST_HOLDINGS: &str = "SELECT record FROM gpu_holdings ORDER BY uuid";

const PUT_HOLDING: &str = "
    INSERT INTO gpu_holdings (uuid, instance, record) VALUES (?1, ?2, ?3)
    ON CONFLICT(uuid) DO UPDATE SET record = excluded.record
    WHERE instance = excluded.instance";

const DELETE_HOLDING: &str = "DELETE FROM gpu_holdings WHERE uuid = ?1";

// Who has a GPU. Nothing else on the worker says so.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Holding {
    pub uuid: String,

    pub kind: Kind,

    pub instance: InstanceId,

    pub attempt: AttemptId,

    pub since: UnixMillis,
}

// What an instance gets when it asks for GPUs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Assigning {
    Assigned(Vec<String>),

    // Others have the GPUs that would do.
    Taken,

    // Its container is tied to a GPU that takes no work now.
    Unusable { uuid: String },
}

fn list_holdings(connection: &Connection) -> Result<Vec<Holding>> {
    records::list(connection, LIST_HOLDINGS, [])
}

// Free GPUs for the instance, of the kind that it prefers most of those that
// have enough of them.
fn choose<'a>(
    instance: &Instance,
    request: &Request,
    gpus: &'a [Gpu],
    held: &[Holding],
) -> Option<Vec<&'a Gpu>> {
    let mut kinds: BTreeMap<&Kind, (usize, Vec<&Gpu>)> = BTreeMap::new();
    for gpu in gpus {
        if !gpu.offered(instance.spec.runtime)
            || held.iter().any(|holding| holding.uuid == gpu.uuid)
            || instance
                .gpu_kind
                .as_ref()
                .is_some_and(|kind| *kind != gpu.kind)
        {
            continue;
        }

        if let Some(preference) = request.preference(&gpu.kind, gpu.memory_mib) {
            kinds
                .entry(&gpu.kind)
                .or_insert((preference, Vec::new()))
                .1
                .push(gpu);
        }
    }

    let count = usize::from(request.count);
    let (_, chosen) = kinds
        .into_values()
        .filter(|(_, free)| free.len() >= count)
        .min_by_key(|(preference, _)| *preference)?;
    Some(chosen.into_iter().take(count).collect())
}

impl WorkerJournal {
    pub fn list_gpu_holdings(&self) -> Result<Vec<Holding>> {
        list_holdings(&self.connection)
    }

    // Gives the instance GPUs of one kind. Asking again for the same attempt, or
    // for a container that keeps its GPUs, answers with the same ones.
    pub fn assign_gpus(
        &mut self,
        instance: &Instance,
        gpus: &[Gpu],
        now: UnixMillis,
    ) -> Result<Assigning> {
        let Some(request) = &instance.spec.resources.gpu else {
            return Ok(Assigning::Assigned(Vec::new()));
        };
        let runtime = instance.spec.runtime;
        let tx = self.connection.write()?;
        let held = list_holdings(&tx)?;
        let mut own: Vec<Holding> = held
            .iter()
            .filter(|holding| holding.instance == instance.id)
            .cloned()
            .collect();
        if own.is_empty() {
            let Some(chosen) = choose(instance, request, gpus, &held) else {
                return Ok(Assigning::Taken);
            };
            own.extend(chosen.into_iter().map(|gpu| Holding {
                uuid: gpu.uuid.clone(),
                kind: gpu.kind.clone(),
                instance: instance.id,
                attempt: instance.attempt,
                since: now,
            }));
        } else if let Some(lost) = own.iter().find(|holding| {
            !gpus
                .iter()
                .any(|gpu| gpu.uuid == holding.uuid && gpu.offered(runtime))
        }) {
            return Ok(Assigning::Unusable {
                uuid: lost.uuid.clone(),
            });
        }

        own.sort_by(|left, right| left.uuid.cmp(&right.uuid));
        for holding in &mut own {
            holding.attempt = instance.attempt;
            records::execute(
                &tx,
                PUT_HOLDING,
                params![holding.uuid, holding.instance, records::encode(holding)?],
            )?;
        }

        tx.commit()?;
        Ok(Assigning::Assigned(
            own.into_iter().map(|holding| holding.uuid).collect(),
        ))
    }

    // Takes back the GPUs of what ended. A container keeps its own until it is
    // removed, since it names them.
    pub fn release_gpus(&mut self) -> Result<()> {
        let tx = self.connection.write()?;
        for holding in list_holdings(&tx)? {
            let instance = execution::get_instance(&tx, holding.instance)?;
            let keeps = match get_attempt(&tx, holding.attempt)? {
                Some(record) if record.cleanup == CleanupState::Pending => true,
                record => instance.is_some_and(|instance| {
                    instance.observed != ObservedState::Removed
                        && (instance.spec.runtime == Runtime::Docker
                            // A start that a crash cut short before the attempt
                            // was recorded goes on with them.
                            || (record.is_none()
                                && instance.attempt == holding.attempt
                                && instance.desired == DesiredState::Running))
                }),
            };
            if !keeps {
                records::execute(&tx, DELETE_HOLDING, [&holding.uuid])?;
            }
        }

        Ok(tx.commit()?)
    }
}

#[cfg(test)]
mod tests;
