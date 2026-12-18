use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    CheckpointId, DesiredState, Instance, InstanceId, ObservedState, RelocationId, RequestId,
    WorkloadId,
    checkpoint::CreateRequest,
    drain::Mode,
    relocation::{MoveRequest, Relocation, State, VolumeMove},
    workload::Workload,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        checkpoints::{self, Use},
        durables, failure, functions,
        instances::{self, update_instance},
        pools,
        workloads::{self, budget, moves},
    },
    named,
    scope::Scope,
};

const INSERT_RELOCATION: &str = "
    INSERT INTO relocations (id, request, instance, state, record)
    VALUES (?1, ?2, ?3, json_extract(?4, '$.state.kind'), ?4)";

const UPDATE_RELOCATION: &str = "
    UPDATE relocations SET record = ?2, state = json_extract(?2, '$.state.kind')
    WHERE id = ?1";

const BY_ID: &str = "SELECT record FROM relocations WHERE id = ?1";

const BY_REQUEST: &str = "SELECT record FROM relocations WHERE request = ?1";

const ALL: &str = "SELECT record FROM relocations ORDER BY rowid";

const ACTIVE_RELOCATIONS: &str = "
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

fn find(connection: &Connection, id: RelocationId) -> Result<Relocation> {
    records::find(connection, BY_ID, [id], Resource::Relocation, id)
}

fn update_relocation(connection: &Connection, record: &Relocation) -> Result<()> {
    records::update(
        connection,
        UPDATE_RELOCATION,
        params![record.id, records::encode(record)?],
        Resource::Relocation,
        record.id,
    )
}

// The relocation that is moving an instance now, if any.
pub(crate) fn moving(connection: &Connection, instance: &Instance) -> Result<Option<Relocation>> {
    records::get(connection, MOVING, [instance.id])
}

// A running standalone sandbox on a worker, or a service replica with
// volumes that `check_movable` accepts: a checkpoint captures a sandbox
// without volumes, and the rest move cold. On a lost worker nothing runs, so
// only the shape is checked.
fn movable(connection: &Connection, instance: &Instance) -> Result<bool> {
    if instance.replaced_by.is_some()
        || pools::owning_member(connection, instance.id)?.is_some()
        || functions::owning_runner(connection, instance.id)?.is_some()
    {
        return Ok(false);
    }

    let lost = failure::lost(connection, instance.worker)?;
    let checked = match workloads::owner(connection, instance.id)? {
        Some(workload) => moves::check_movable(connection, &workload, instance, lost),
        None if lost => checkpoints::check_standalone_shape(connection, instance),
        None => checkpoints::check_standalone(connection, instance),
    };
    Ok(checked.is_ok())
}

// Whether a drain still has to move this instance: it is movable and the
// drain has not tried yet. A move that failed leaves it to the operator, and
// so does a sandbox pinned to the worker.
pub(crate) fn drain_pending(
    connection: &Connection,
    instance: &Instance,
    drain: RequestId,
) -> Result<bool> {
    if moving(connection, instance)?.is_some() {
        return Ok(true);
    }

    Ok(instance.spec.placement.node.is_none()
        && movable(connection, instance)?
        && !records::exists(connection, DRAIN_TRIED, params![instance.id, drain])?)
}

// How a move starts. A sandbox whose worker was lost starts cold elsewhere,
// its volumes restored from their newest backups. A sandbox that mounts
// volumes cannot be checkpointed; it stops, its volumes move, and it starts
// again on the target. Any other sandbox pauses in a checkpoint.
fn first_step(
    tx: &Connection,
    instance: &Instance,
    workload: Option<&Workload>,
    lost: bool,
) -> Result<(Option<CheckpointId>, Vec<VolumeMove>, State)> {
    if instance.spec.mounts.is_empty() && !lost {
        let checkpoint = checkpoints::insert(
            tx,
            &CreateRequest {
                request_id: RequestId::new(),
                instance: instance.id.to_string(),
                name: None,
                keep_running: false,
            },
            instance,
            None,
            Use::Kept,
        )?;
        return Ok((Some(checkpoint.id), Vec::new(), State::Checkpointing));
    }

    if workload.is_none() {
        if lost {
            checkpoints::check_standalone_shape(tx, instance)?;
        } else {
            checkpoints::check_standalone(tx, instance)?;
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
    Ok((None, volumes, State::Stopping))
}

// The move made under a request ID, if its sandbox is in `scope`; another
// project's move reads as a request ID already used.
fn replayed(
    connection: &Connection,
    scope: Scope,
    request: RequestId,
) -> Result<Option<Relocation>> {
    let Some(record) = records::get::<Relocation>(connection, BY_REQUEST, [request])? else {
        return Ok(None);
    };
    if named::get_named::<Instance>(connection, scope, &Target::Id(record.instance))?.is_none() {
        return Err(StoreError::conflict(
            "request ID was already used for another move",
        ));
    }
    Ok(Some(record))
}

impl ControllerStore {
    // The sandboxes and replicas with volumes that draining workers still
    // have to move, with the drain that moves each; a workload's replicas
    // move only as far as its disruption budget allows.
    pub fn drain_moves(&self) -> Result<Vec<(RequestId, Instance)>> {
        let mut moves = Vec::new();
        let mut spare: BTreeMap<WorkloadId, u16> = BTreeMap::new();
        for policy in self.list_node_policies()? {
            if !matches!(policy.mode, Mode::Draining { .. }) {
                continue;
            }

            let instances: Vec<Instance> =
                records::list(&self.connection, ON_WORKER, [policy.node])?;
            for instance in instances {
                if moving(&self.connection, &instance)?.is_some()
                    || !drain_pending(&self.connection, &instance, policy.request_id)?
                {
                    continue;
                }

                if let Some(workload) = workloads::owner(&self.connection, instance.id)?
                    && let Some(allowance) = budget::allowance(&self.connection, &workload)?
                    && budget::instance_ready(&self.connection, &instance)?
                {
                    let spare = spare
                        .entry(workload.id)
                        .or_insert_with(|| allowance.spare());
                    if *spare == 0 {
                        continue;
                    }

                    *spare -= 1;
                }

                moves.push((policy.request_id, instance));
            }
        }
        Ok(moves)
    }

    // Accepts a move of a running standalone sandbox on a worker and starts
    // the checkpoint that pauses it, in one transaction.
    pub fn create_relocation(
        &mut self,
        target: impl Into<Target<InstanceId>>,
        request: &MoveRequest,
        drain: Option<RequestId>,
    ) -> Result<Relocation> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(record) = replayed(&tx, self.scope, request.request_id)? {
            return Ok(record);
        }

        if request.request_id.is_internal() {
            return Err(StoreError::conflict(
                "a move requires an operator request identity",
            ));
        }

        let instance: Instance = named::find_named(&tx, self.scope, &target)?;
        let worker = instance.worker;
        if request.node == Some(worker) {
            return Err(StoreError::conflict(
                "the sandbox already runs on that worker",
            ));
        }

        if let Some(node) = instance.spec.placement.node
            && request.node.is_none()
        {
            return Err(StoreError::conflict(format!(
                "the sandbox is pinned to worker {node}; name the worker to move it to with --node"
            )));
        }

        if moving(&tx, &instance)?.is_some() {
            return Err(StoreError::busy("the sandbox is already moving"));
        }

        if instance.replaced_by.is_some() {
            return Err(StoreError::conflict("the sandbox was already replaced"));
        }

        let lost = failure::lost(&tx, worker)?;
        let workload = workloads::owner(&tx, instance.id)?;
        if let Some(workload) = &workload {
            moves::check_movable(&tx, workload, &instance, lost)?;
            // A lost worker's replica is down already.
            if !lost && !request.force {
                budget::admit(&tx, workload, &instance)?;
            }
        }

        let (checkpoint, volumes, state) = first_step(&tx, &instance, workload.as_ref(), lost)?;
        checkpoints::discard_in_place(&tx, instance.id, lost)?;
        let record = Relocation {
            id: RelocationId::new(),
            request_id: request.request_id,
            instance: instance.id,
            name: workload
                .as_ref()
                .map_or_else(|| instance.spec.name.to_string(), |w| w.name.clone()),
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
        records::execute(
            &tx,
            INSERT_RELOCATION,
            params![
                record.id,
                record.request_id,
                record.instance,
                records::encode(&record)?
            ],
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Standalone sandboxes with volumes and a restart policy, durable
    // sandboxes with volumes, and service replicas with volumes, whose worker
    // was lost, that aren't pinned to it, and that no move has tried to bring
    // back.
    pub fn recovery_moves(&self) -> Result<Vec<Instance>> {
        let mut found = Vec::new();
        for worker in self.list_lost_workers()? {
            let instances: Vec<Instance> =
                records::list(&self.connection, ON_WORKER, [worker.node])?;
            for instance in instances {
                let service = workloads::owner(&self.connection, instance.id)?.is_some();
                let durable = durables::holds(&self.connection, &instance)?;
                if instance.spec.mounts.is_empty()
                    || instance.spec.placement.node.is_some()
                    || !service && !durable && instance.spec.restart.is_never()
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

    pub fn list_relocations(&self) -> Result<Vec<Relocation>> {
        records::list(&self.connection, ALL, [])
    }

    pub fn list_active_relocations(&self) -> Result<Vec<Relocation>> {
        records::list(&self.connection, ACTIVE_RELOCATIONS, [])
    }

    pub fn get_relocation_request(&self, request: RequestId) -> Result<Option<Relocation>> {
        replayed(&self.connection, self.scope, request)
    }

    pub fn find_relocation(&self, id: RelocationId) -> Result<Relocation> {
        find(&self.connection, id)
    }

    // Saves the next step of a relocation if nothing else changed it first.
    pub fn advance_relocation(&mut self, expected: &Relocation, next: &Relocation) -> Result<bool> {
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

        update_relocation(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }

    // Gives a reverted move's source its name back once the replacement
    // stopped holding it.
    pub fn reclaim_relocated_name(&mut self, record: &Relocation) -> Result<Instance> {
        let tx = self.connection.write()?;
        let mut source = instances::find(&tx, record.instance)?;
        if source.replaced_by.is_some() {
            if let Some(replacement) = record.replacement {
                let replacement = instances::find(&tx, replacement)?;
                if replacement.observed != ObservedState::Removed {
                    return Err(StoreError::busy(
                        "the replacement still holds the sandbox's name",
                    ));
                }
            }

            source.replaced_by = None;
            update_instance(&tx, &source)?;
        }

        tx.commit()?;
        Ok(source)
    }
}

#[cfg(test)]
mod tests;
