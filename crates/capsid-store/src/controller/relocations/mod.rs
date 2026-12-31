pub(crate) mod steps;

use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, Instance, InstanceId, NodeId, ObservedState, RelocationId, RequestId, VolumeId,
    WorkloadId, checkpoint,
    drain::Mode,
    relocation::{MoveRequest, Relocation, State},
    time::UnixMillis,
    workload::{self, Workload},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, checkpoints, durables, failure, functions, instances, management,
        placement,
        pools::{self, PoolAccess},
        workloads::{self, budget, moves},
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const INSERT_RELOCATION: &str = "
    INSERT INTO relocations (id, instance, state, record)
    VALUES (?1, ?2, json_extract(?3, '$.state.kind'), ?3)";

const UPDATE_RELOCATION: &str = "
    UPDATE relocations SET record = ?2, state = json_extract(?2, '$.state.kind')
    WHERE id = ?1";

const RELOCATION_BY_ID: &str = "SELECT record FROM relocations WHERE id = ?1";

const LIST_RELOCATIONS: &str = "SELECT record FROM relocations ORDER BY rowid";

const LIST_ACTIVE_RELOCATIONS: &str = "
    SELECT record FROM relocations
    WHERE state NOT IN ('moved', 'failed')
    ORDER BY rowid";

const ACTIVE_RELOCATION_BY_INSTANCE: &str = "
    SELECT record FROM relocations
    WHERE instance = ?1 AND state NOT IN ('moved', 'failed')";

const RELOCATION_EXISTS_BY_CAUSE: &str = "
    SELECT EXISTS(
        SELECT 1 FROM relocations
        WHERE instance = ?1 AND json_extract(record, '$.cause') = ?2
    )";

const LIST_INSTANCES_BY_WORKER: &str = "
    SELECT record FROM instances WHERE node = ?1 AND state <> 'removed' ORDER BY rowid";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    relocation: RelocationId,

    subject: Subject,

    target: String,

    request: MoveRequest,
}

// What a person asked to move: a sandbox, or a service, one of whose replicas
// moves.
#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
enum Subject {
    Instance(InstanceId),

    Workload(WorkloadId),
}

// A sandbox that a drain or the loss of its worker has to move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WantedMove {
    // The drain or the loss.
    pub cause: RequestId,

    pub instance: Instance,
}

fn find(connection: &Connection, id: RelocationId) -> Result<Relocation> {
    records::find(connection, RELOCATION_BY_ID, [id], Resource::Relocation, id)
}

pub(crate) fn insert_relocation(
    connection: &Connection,
    instance: &Instance,
    request_id: RequestId,
    node: Option<NodeId>,
    cause: Option<RequestId>,
) -> Result<Relocation> {
    let workload = workloads::get_owner(connection, instance.id)?;
    let record = Relocation {
        id: RelocationId::new(),
        request_id,
        instance: instance.id,
        name: workload
            .as_ref()
            .map_or_else(|| instance.spec.name.to_string(), |w| w.name.to_string()),
        workload: workload.map(|workload| workload.id),
        from: instance.worker,
        node,
        cause,
        checkpoint: None,
        volumes: Vec::new(),
        wake: false,
        saved_at: None,
        state: State::Placing,
        blocked: None,
    };
    records::execute(
        connection,
        INSERT_RELOCATION,
        params![record.id, record.instance, records::encode(&record)?],
    )?;
    Ok(record)
}

pub(crate) fn update_relocation(connection: &Connection, record: &Relocation) -> Result<()> {
    records::update(
        connection,
        UPDATE_RELOCATION,
        params![record.id, records::encode(record)?],
        Resource::Relocation,
        record.id,
    )
}

// The relocation that is moving an instance now, if any.
pub(crate) fn moving(connection: &Connection, instance: InstanceId) -> Result<Option<Relocation>> {
    records::get(connection, ACTIVE_RELOCATION_BY_INSTANCE, [instance])
}

// The same once it takes the instance away: until it ends, nothing else starts,
// stops, or removes the instance.
pub(crate) fn under_way(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Relocation>> {
    Ok(moving(connection, instance)?.filter(|record| !record.state.undisturbed()))
}

// Whether a volume is on its way to another worker with its sandbox.
pub(crate) fn carries(connection: &Connection, volume: VolumeId) -> Result<bool> {
    let active: Vec<Relocation> = records::list(connection, LIST_ACTIVE_RELOCATIONS, [])?;
    Ok(active
        .iter()
        .any(|record| record.volumes.iter().any(|moving| moving.from == volume)))
}

// Takes a sleeping sandbox to its standby, whose copies are whole, as the worker
// it sleeps on is lost.
pub(crate) fn fail_over(connection: &Connection, instance: &Instance) -> Result<()> {
    let Some(sleep) = &instance.sleep else {
        return Ok(());
    };
    let Some(standby) = sleep.whole_standby() else {
        return Ok(());
    };
    let pending = moving(connection, instance.id)?;
    if pending
        .as_ref()
        .is_some_and(|record| !record.state.undisturbed())
    {
        return Ok(());
    }

    let record = match pending {
        Some(record) => record,
        None => insert_relocation(connection, instance, RequestId::new(), None, None)?,
    };
    update_relocation(
        connection,
        &Relocation {
            node: Some(standby.node),
            checkpoint: Some(sleep.checkpoint),
            volumes: standby.volumes.clone(),
            state: State::Copying,
            blocked: None,
            ..record
        },
    )
}

// Whether a sandbox that doesn't run goes on from a checkpoint later, which can
// travel to another worker.
fn rests(connection: &Connection, instance: &Instance) -> Result<bool> {
    Ok(instance.desired == DesiredState::Stopped
        && checkpoints::resumable(connection, instance)?
            .is_some_and(|record| matches!(record.state, checkpoint::State::Ready)))
}

// A sandbox that runs or sleeps on its worker, or a service's replica that
// `moves::check_movable` accepts. On a lost worker nothing runs, so only the
// shape is checked.
fn check_movable(connection: &Connection, instance: &Instance) -> Result<()> {
    if instance.replaced_by.is_some() {
        return Err(StoreError::conflict("the sandbox was already replaced"));
    }

    let settled = failure::lost(connection, instance.worker)? || rests(connection, instance)?;
    match workloads::get_owner(connection, instance.id)? {
        Some(workload) => moves::check_movable(connection, &workload, instance, settled),
        None if settled => checkpoints::check_standalone_shape(connection, instance),
        None => checkpoints::check_standalone(connection, instance),
    }
}

// Whether a drain or a lost worker can still move an instance: it is movable
// and the same cause has not tried yet. A move that failed leaves it to the
// operator, and so does a sandbox pinned to the worker.
fn untried(connection: &Connection, instance: &Instance, cause: RequestId) -> Result<bool> {
    if instance.spec.placement.node.is_some()
        || pools::get_owning_member(connection, instance.id)?.is_some()
        || functions::owning_runner(connection, instance.id)?.is_some()
        || records::exists(
            connection,
            RELOCATION_EXISTS_BY_CAUSE,
            params![instance.id, cause],
        )?
    {
        return Ok(false);
    }

    placement::admitted(check_movable(connection, instance))
}

// Whether a drain still has to move this instance.
pub(crate) fn drain_pending(
    connection: &Connection,
    instance: &Instance,
    drain: RequestId,
) -> Result<bool> {
    Ok(moving(connection, instance.id)?.is_some() || untried(connection, instance, drain)?)
}

fn replay(
    connection: &Connection,
    scope: Scope,
    request: &MoveRequest,
    matches: impl FnOnce(&Subject, &str) -> bool,
) -> Result<Option<Relocation>> {
    receipts::replay(
        connection,
        scope,
        RequestKind::Relocation,
        request.request_id,
        |old: Receipt| {
            (old.request == *request && matches(&old.subject, &old.target))
                .then_some(old.relocation)
        },
    )?
    .map(|id| find(connection, id))
    .transpose()
}

// Accepts the move of a sandbox. Nothing happens to the sandbox before the move
// has found another worker for it.
fn accept(
    connection: &Connection,
    instance: &Instance,
    request: &MoveRequest,
    cause: Option<RequestId>,
) -> Result<Relocation> {
    if request.node == Some(instance.worker) {
        return Err(StoreError::conflict(
            "the sandbox is already on that worker",
        ));
    }

    if let Some(node) = instance.spec.placement.node
        && request.node.is_none()
    {
        return Err(StoreError::conflict(format!(
            "the sandbox is pinned to worker {node}; name the worker to move it to with --node"
        )));
    }

    if moving(connection, instance.id)?.is_some() {
        return Err(StoreError::busy("the sandbox is already moving"));
    }

    check_movable(connection, instance)?;
    // A replica that is down already, with its worker or asleep, takes nothing
    // from the budget.
    if let Some(workload) = workloads::get_owner(connection, instance.id)?
        && instance.desired == DesiredState::Running
        && !failure::lost(connection, instance.worker)?
        && !request.force
    {
        budget::admit(connection, &workload, instance)?;
    }

    insert_relocation(
        connection,
        instance,
        request.request_id,
        request.node,
        cause,
    )
}

// The replica of a service that moves when a person asks to move the service.
fn serving_replica(connection: &Connection, workload: &Workload) -> Result<Instance> {
    let id = workload
        .replicas
        .iter()
        .find_map(|replica| match replica.state {
            workload::State::Bound { instance } => Some(instance),
            _ => None,
        })
        .ok_or_else(|| StoreError::conflict("the service has no serving replica to move"))?;
    instances::find(connection, id)
}

impl ControllerStore {
    // The sandboxes and replicas that draining workers still have to move, with
    // the drain that moves each; a workload's replicas move only as far as its
    // disruption budget allows. Those that sleep come last, since nobody waits
    // for them.
    pub fn drain_moves(&self) -> Result<Vec<WantedMove>> {
        let mut moves = Vec::new();
        let mut spare: BTreeMap<WorkloadId, u16> = BTreeMap::new();
        for policy in self.list_node_policies()? {
            if !matches!(policy.mode, Mode::Draining { .. }) {
                continue;
            }

            let instances: Vec<Instance> =
                records::list(&self.connection, LIST_INSTANCES_BY_WORKER, [policy.node])?;
            for instance in instances {
                if moving(&self.connection, instance.id)?.is_some()
                    || !untried(&self.connection, &instance, policy.request_id)?
                {
                    continue;
                }

                if let Some(workload) = workloads::get_owner(&self.connection, instance.id)?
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

                moves.push(WantedMove {
                    cause: policy.request_id,
                    instance,
                });
            }
        }

        moves.sort_by_key(|wanted| wanted.instance.desired != DesiredState::Running);
        Ok(moves)
    }

    // Moves a sandbox for a person who asked for it.
    pub fn move_instance(
        &mut self,
        target: impl Into<Target<InstanceId>>,
        request: &MoveRequest,
        now: UnixMillis,
    ) -> Result<Relocation> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = replay(
            &tx,
            self.scope,
            request,
            |subject, original| matches!(subject, Subject::Instance(id) if target.matches(id, original)),
        )?;
        if let Some(record) = replayed {
            return Ok(record);
        }

        let instance: Instance = named::find_named(&tx, self.scope, &target)?;
        pools::access(&tx, instance.id, PoolAccess::Lifecycle)?;
        if management::busy(&tx, instance.id)? {
            return Err(StoreError::conflict(
                "instance is owned by a file-management operation",
            ));
        }

        let record = accept(&tx, &instance, request, None)?;
        let receipt = Receipt {
            relocation: record.id,
            subject: Subject::Instance(instance.id),
            target: target.to_string(),
            request: request.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Relocation,
            request.request_id,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Moves the serving replica of a service for a person who asked for it.
    pub fn move_workload(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        request: &MoveRequest,
        now: UnixMillis,
    ) -> Result<Relocation> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = replay(
            &tx,
            self.scope,
            request,
            |subject, original| matches!(subject, Subject::Workload(id) if target.matches(id, original)),
        )?;
        if let Some(record) = replayed {
            return Ok(record);
        }

        let workload: Workload = named::find_named(&tx, self.scope, &target)?;
        let instance = serving_replica(&tx, &workload)?;
        let record = accept(&tx, &instance, request, None)?;
        let receipt = Receipt {
            relocation: record.id,
            subject: Subject::Workload(workload.id),
            target: target.to_string(),
            request: request.clone(),
        };
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Relocation,
            request.request_id,
            &receipt,
            now,
        )?;
        tx.commit()?;
        Ok(record)
    }

    // Moves a sandbox to whichever worker takes it, for a drain or a lost worker,
    // or, without a cause, for somebody who waits for it to wake.
    pub fn create_relocation(
        &mut self,
        instance: InstanceId,
        cause: Option<RequestId>,
    ) -> Result<Relocation> {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        };
        let tx = self.connection.write()?;
        let instance = instances::find(&tx, instance)?;
        let record = accept(&tx, &instance, &request, cause)?;
        tx.commit()?;
        Ok(record)
    }

    // Standalone sandboxes with volumes and a restart policy, durable
    // sandboxes with volumes, and service replicas with volumes that they can't
    // do without, whose worker was lost, that aren't pinned to it, and that no
    // move has tried to bring back.
    pub fn recovery_moves(&self) -> Result<Vec<WantedMove>> {
        let mut found = Vec::new();
        for worker in self.list_lost_workers()? {
            let instances: Vec<Instance> =
                records::list(&self.connection, LIST_INSTANCES_BY_WORKER, [worker.node])?;
            for instance in instances {
                let service = workloads::get_owner(&self.connection, instance.id)?.is_some();
                let durable = durables::holds(&self.connection, &instance)?;
                if instance.spec.mounts.is_empty()
                    || instance.spec.rebuild.is_some()
                    || !service && !durable && instance.spec.restart.is_never()
                    || instance.desired == DesiredState::Absent
                    || !matches!(
                        instance.observed,
                        ObservedState::Failed { .. } | ObservedState::Interrupted { .. }
                    )
                    || moving(&self.connection, instance.id)?.is_some()
                    || !untried(&self.connection, &instance, worker.request_id)?
                {
                    continue;
                }

                found.push(WantedMove {
                    cause: worker.request_id,
                    instance,
                });
            }
        }
        Ok(found)
    }

    pub fn list_relocations(&self) -> Result<Vec<Relocation>> {
        records::list(&self.connection, LIST_RELOCATIONS, [])
    }

    pub fn list_active_relocations(&self) -> Result<Vec<Relocation>> {
        records::list(&self.connection, LIST_ACTIVE_RELOCATIONS, [])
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

        update_relocation(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
