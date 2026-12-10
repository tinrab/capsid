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

fn holdings(connection: &Connection) -> Result<Vec<Holding>> {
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
    pub fn gpu_holdings(&self) -> Result<Vec<Holding>> {
        holdings(&self.connection)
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
        let held = holdings(&tx)?;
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
        for holding in holdings(&tx)? {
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

        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{
        gpu::{Request, State},
        testing::gpu,
        worker::WorkerRecord,
    };

    use super::*;
    use crate::testing::Fixture;

    fn wanting(runtime: Runtime, count: u8) -> Result<Fixture> {
        let mut fixture = Fixture::create()?;
        let spec = &mut fixture.delivery.command.instance.spec;
        spec.runtime = runtime;
        spec.resources.gpu = Some(Request {
            kinds: vec![Kind::create("h100-80gb")?, Kind::create("a100-80gb")?],
            count,
            memory_mib: 0,
        });
        fixture.journal.accept_execution(&fixture.delivery)?;
        Ok(fixture)
    }

    fn ended(fixture: &mut Fixture) -> Result {
        let instance = &fixture.delivery.command.instance;
        fixture.journal.put(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: capsid_host::boot_id()?,
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        })?;
        Ok(())
    }

    #[test]
    fn test_gpus_of_one_kind_go_to_one_instance_until_it_ends() -> Result {
        let mut fixture = wanting(Runtime::Gvisor, 2)?;
        let instance = fixture.delivery.command.instance.clone();
        let gpus = [
            gpu("one", "h100-80gb"),
            gpu("two", "a100-80gb"),
            gpu("three", "a100-80gb"),
        ];
        let now = UnixMillis::now();
        let assigned = Assigning::Assigned(vec!["three".to_owned(), "two".to_owned()]);
        let journal = &mut fixture.journal;
        assert_eq!(journal.assign_gpus(&instance, &gpus, now)?, assigned);
        // A crash before the attempt was recorded changes nothing.
        journal.release_gpus()?;
        assert_eq!(journal.assign_gpus(&instance, &gpus, now)?, assigned);

        let mut other = instance.clone();
        other.id = InstanceId::new();
        assert_eq!(journal.assign_gpus(&other, &gpus, now)?, Assigning::Taken);
        ended(&mut fixture)?;
        fixture.journal.release_gpus()?;
        assert_eq!(fixture.journal.gpu_holdings()?.len(), 0);
        assert_eq!(fixture.journal.assign_gpus(&other, &gpus, now)?, assigned);
        // The controller does not know this one, so nothing can run for it.
        fixture.journal.release_gpus()?;
        assert_eq!(fixture.journal.gpu_holdings()?.len(), 0);
        Ok(())
    }

    #[test]
    fn test_a_stopped_container_keeps_its_gpu_and_waits_if_it_fails() -> Result {
        let mut fixture = wanting(Runtime::Docker, 1)?;
        let instance = fixture.delivery.command.instance.clone();
        let mut gpus = [gpu("one", "h100-80gb"), gpu("two", "h100-80gb")];
        let now = UnixMillis::now();
        fixture.journal.assign_gpus(&instance, &gpus, now)?;
        ended(&mut fixture)?;
        fixture.journal.release_gpus()?;
        assert_eq!(fixture.journal.gpu_holdings()?.len(), 1);
        gpus[0].state = State::Unhealthy {
            reason: "Reset".to_owned(),
        };
        assert_eq!(
            fixture.journal.assign_gpus(&instance, &gpus, now)?,
            Assigning::Unusable {
                uuid: "one".to_owned()
            }
        );
        Ok(())
    }
}
