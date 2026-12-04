use capsid_model::{
    DesiredState, Instance, ObservedState, RequestId,
    checkpoint::CreateRequest,
    drain::Mode,
    relocation::{MoveRequest, Relocation, State, VolumeMove},
};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::{
    controller::{
        ControllerStore, Resource, StoreError, checkpoints, find_instance, put_instance, records,
        workloads::{self, moves},
    },
    named,
};

const INSERT: &str = "
    INSERT INTO relocations (id, request, instance, state, record)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4)";

const UPDATE: &str = "
    UPDATE relocations SET record = ?2, state = json_extract(?2, '$.state.kind')
    WHERE id = ?1";

const BY_ID: &str = "SELECT record FROM relocations WHERE id = ?1";

const BY_REQUEST: &str = "SELECT record FROM relocations WHERE request = ?1";

const ALL: &str = "SELECT record FROM relocations ORDER BY rowid";

const ACTIVE: &str = "
    SELECT record FROM relocations
    WHERE state NOT IN ('moved', 'failed')
    ORDER BY rowid";

const MOVING: &str = "
    SELECT record FROM relocations
    WHERE instance = ?1 AND state NOT IN ('moved', 'failed')";

const DRAIN_TRIED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM relocations
        WHERE instance = ?1 AND json_extract(record, '$.drain') = ?2
    )";

const ON_WORKER: &str = "
    SELECT record FROM instances WHERE worker = ?1 AND state <> 'removed' ORDER BY rowid";

const TRIED: &str = "SELECT EXISTS(SELECT 1 FROM relocations WHERE instance = ?1)";

fn find(connection: &Connection, id: Uuid) -> Result<Relocation, StoreError> {
    records::find(
        connection,
        BY_ID,
        [id.to_string()],
        Resource::Relocation,
        id,
    )
}

fn save(connection: &Connection, record: &Relocation) -> Result<(), StoreError> {
    connection.execute(
        UPDATE,
        params![record.id.to_string(), records::encode(record)?],
    )?;
    Ok(())
}

// The relocation that is moving an instance now, if any.
pub(crate) fn moving(
    connection: &Connection,
    instance: &Instance,
) -> Result<Option<Relocation>, StoreError> {
    let value: Option<String> = connection
        .query_row(MOVING, [instance.id], |row| row.get(0))
        .optional()?;
    value.as_deref().map(records::decode).transpose()
}

// A running standalone sandbox on a worker, or the replica of a
// single-replica service with volumes: a checkpoint captures a sandbox
// without volumes, and the rest move cold. On a lost worker nothing runs, so
// only the shape is checked.
fn movable(connection: &Connection, instance: &Instance) -> Result<bool, StoreError> {
    let Some(worker) = instance.worker else {
        return Ok(false);
    };
    if instance.replaced_by.is_some() {
        return Ok(false);
    }

    let lost = super::failure::lost(connection, worker)?;
    let checked = match workloads::owner(connection, instance.id)? {
        Some(workload) => moves::check_movable(connection, &workload, instance, lost),
        None if lost => checkpoints::check_standalone_shape(connection, instance),
        None => checkpoints::check_standalone(connection, instance),
    };
    Ok(checked.is_ok())
}

// Whether a drain still has to move this instance: it is movable and the
// drain has not tried yet. A move that failed leaves it to the operator.
pub(crate) fn drain_pending(
    connection: &Connection,
    instance: &Instance,
    drain: RequestId,
) -> Result<bool, StoreError> {
    if moving(connection, instance)?.is_some() {
        return Ok(true);
    }

    Ok(movable(connection, instance)?
        && !records::exists(connection, DRAIN_TRIED, params![instance.id, drain])?)
}

impl ControllerStore {
    // The standalone sandboxes that draining workers still have to move,
    // with the drain that moves each.
    pub fn drain_moves(&self) -> Result<Vec<(RequestId, Instance)>, StoreError> {
        let mut moves = Vec::new();
        for policy in self.list_node_policies()? {
            if !matches!(policy.mode, Mode::Draining { .. }) {
                continue;
            }

            let instances: Vec<Instance> =
                records::list(&self.connection, ON_WORKER, [policy.node])?;
            for instance in instances {
                if moving(&self.connection, &instance)?.is_none()
                    && drain_pending(&self.connection, &instance, policy.request_id)?
                {
                    moves.push((policy.request_id, instance));
                }
            }
        }
        Ok(moves)
    }

    // Accepts a move of a running standalone sandbox on a worker and starts
    // the checkpoint that pauses it, in one transaction.
    pub fn create_relocation(
        &mut self,
        target: &str,
        request: &MoveRequest,
        drain: Option<RequestId>,
    ) -> Result<Relocation, StoreError> {
        let tx = self.connection.write()?;
        if let Some(record) = records::get::<Relocation>(&tx, BY_REQUEST, [request.request_id])? {
            return Ok(record);
        }

        if request.request_id.is_internal() {
            return Err(StoreError::conflict(
                "a move requires an operator request identity",
            ));
        }

        let instance: Instance = named::find_named(&tx, self.scope, target)?;
        let Some(worker) = instance.worker else {
            return Err(StoreError::conflict(
                "only a sandbox on a cluster worker can move",
            ));
        };

        if request.node == Some(worker) {
            return Err(StoreError::conflict(
                "the sandbox already runs on that worker",
            ));
        }

        if moving(&tx, &instance)?.is_some() {
            return Err(StoreError::busy("the sandbox is already moving"));
        }

        if instance.replaced_by.is_some() {
            return Err(StoreError::conflict("the sandbox was already replaced"));
        }

        // A sandbox whose worker was lost starts cold elsewhere, its volumes
        // restored from their newest backups. A sandbox that mounts volumes
        // cannot be checkpointed; it stops, its volumes move, and it starts
        // again on the target.
        let lost = super::failure::lost(&tx, worker)?;
        let workload = workloads::owner(&tx, instance.id)?;
        if let Some(workload) = &workload {
            moves::check_movable(&tx, workload, &instance, lost)?;
        }

        let (checkpoint, volumes, state) = if instance.spec.mounts.is_empty() && !lost {
            let checkpoint = checkpoints::insert(
                &tx,
                &CreateRequest {
                    request_id: RequestId::new(),
                    instance: instance.id.to_string(),
                    name: None,
                },
                &instance,
                None,
            )?;
            (Some(checkpoint.id), Vec::new(), State::Checkpointing)
        } else {
            if workload.is_none() {
                if lost {
                    checkpoints::check_standalone_shape(&tx, &instance)?;
                } else {
                    checkpoints::check_standalone(&tx, &instance)?;
                }
            }

            let volumes = instance
                .spec
                .mounts
                .iter()
                .map(|mount| VolumeMove {
                    from: mount.volume,
                    request_id: RequestId::new(),
                    to: None,
                    restored: None,
                })
                .collect();
            (None, volumes, State::Stopping)
        };
        let record = Relocation {
            id: Uuid::new_v4(),
            request_id: request.request_id,
            instance: instance.id,
            name: workload
                .as_ref()
                .map_or_else(|| instance.spec.name.to_string(), |w| w.name.to_string()),
            workload: workload.map(|workload| workload.id),
            node: request.node,
            drain,
            checkpoint,
            volumes,
            replacement_request: RequestId::new(),
            replacement: None,
            state,
            blocked: None,
        };
        tx.execute(
            INSERT,
            params![
                record.id.to_string(),
                record.request_id,
                record.instance,
                records::encode(&record)?
            ],
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Standalone sandboxes with volumes and a restart policy, and service
    // replicas with volumes, whose worker was lost and that no move has tried
    // to bring back.
    pub fn recovery_moves(&self) -> Result<Vec<Instance>, StoreError> {
        let mut found = Vec::new();
        for worker in self.list_lost_workers()? {
            let instances: Vec<Instance> =
                records::list(&self.connection, ON_WORKER, [worker.node])?;
            for instance in instances {
                let service = workloads::owner(&self.connection, instance.id)?.is_some();
                if instance.spec.mounts.is_empty()
                    || !service && instance.spec.restart.is_never()
                    || instance.desired == DesiredState::Absent
                    || !matches!(instance.observed, ObservedState::Failed { .. })
                    || !movable(&self.connection, &instance)?
                    || records::exists(&self.connection, TRIED, [instance.id])?
                {
                    continue;
                }

                found.push(instance);
            }
        }
        Ok(found)
    }

    pub fn list_relocations(&self) -> Result<Vec<Relocation>, StoreError> {
        records::list(&self.connection, ALL, [])
    }

    pub fn list_active_relocations(&self) -> Result<Vec<Relocation>, StoreError> {
        records::list(&self.connection, ACTIVE, [])
    }

    pub fn find_relocation_request(
        &self,
        request: RequestId,
    ) -> Result<Option<Relocation>, StoreError> {
        records::get(&self.connection, BY_REQUEST, [request])
    }

    pub fn find_relocation(&self, id: Uuid) -> Result<Relocation, StoreError> {
        find(&self.connection, id)
    }

    // Saves the next step of a relocation if nothing else changed it first.
    pub fn advance_relocation(
        &mut self,
        expected: &Relocation,
        next: &Relocation,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        if find(&tx, expected.id)? != *expected {
            return Ok(false);
        }

        if next.id != expected.id
            || next.instance != expected.instance
            || next.checkpoint != expected.checkpoint
            || next.replacement_request != expected.replacement_request
            || next.volumes.len() != expected.volumes.len()
            || next
                .volumes
                .iter()
                .zip(&expected.volumes)
                .any(|(next, old)| next.from != old.from || next.request_id != old.request_id)
        {
            return Err(StoreError::conflict(
                "relocation step changed its accepted identity",
            ));
        }

        save(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    // Gives a reverted move's source its name back once the replacement
    // stopped holding it.
    pub fn reclaim_relocated_name(&mut self, record: &Relocation) -> Result<Instance, StoreError> {
        let tx = self.connection.write()?;
        let mut source = find_instance(&tx, record.instance)?;
        if source.replaced_by.is_some() {
            if let Some(replacement) = record.replacement {
                let replacement = find_instance(&tx, replacement)?;
                if replacement.observed != ObservedState::Removed {
                    return Err(StoreError::busy(
                        "the replacement still holds the sandbox's name",
                    ));
                }
            }

            source.replaced_by = None;
            put_instance(&tx, &source)?;
        }

        tx.commit()?;
        Ok(source)
    }
}

#[cfg(test)]
mod tests;
