pub(crate) mod steps;

use std::collections::BTreeMap;

use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    DesiredState, Instance, InstanceId, NodeId, ObservedState, RelocationId, RequestId, VolumeId,
    WorkloadId, checkpoint,
    drain::Mode,
    relocation::{MoveRequest, Relocation, State},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, checkpoints, durables, failure, functions, pools,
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

const TRIED: &str = "
    SELECT EXISTS(
        SELECT 1 FROM relocations
        WHERE instance = ?1 AND json_extract(record, '$.cause') = ?2
    )";

const ON_WORKER: &str = "
    SELECT record FROM instances WHERE worker = ?1 AND state <> 'removed' ORDER BY rowid";

fn find(connection: &Connection, id: RelocationId) -> Result<Relocation> {
    records::find(connection, BY_ID, [id], Resource::Relocation, id)
}

pub(crate) fn insert(
    tx: &Connection,
    instance: &Instance,
    request_id: RequestId,
    node: Option<NodeId>,
    cause: Option<RequestId>,
) -> Result<Relocation> {
    let workload = workloads::owner(tx, instance.id)?;
    let record = Relocation {
        id: RelocationId::new(),
        request_id,
        instance: instance.id,
        name: workload
            .as_ref()
            .map_or_else(|| instance.spec.name.to_string(), |w| w.name.clone()),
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
        tx,
        INSERT_RELOCATION,
        params![
            record.id,
            record.request_id,
            record.instance,
            records::encode(&record)?
        ],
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
    records::get(connection, MOVING, [instance])
}

// The same once it found a worker: until it ends, nothing else starts, stops, or
// removes the instance.
pub(crate) fn under_way(
    connection: &Connection,
    instance: InstanceId,
) -> Result<Option<Relocation>> {
    Ok(moving(connection, instance)?.filter(|record| record.state != State::Placing))
}

// Whether a volume is on its way to another worker with its sandbox.
pub(crate) fn carries(connection: &Connection, volume: VolumeId) -> Result<bool> {
    let active: Vec<Relocation> = records::list(connection, ACTIVE_RELOCATIONS, [])?;
    Ok(active
        .iter()
        .any(|record| record.volumes.iter().any(|moving| moving.from == volume)))
}

// Takes a sleeping sandbox to its standby, whose copies are whole, as the worker
// it sleeps on is lost.
pub(crate) fn fail_over(tx: &Connection, instance: &Instance) -> Result<()> {
    let Some(sleep) = &instance.sleep else {
        return Ok(());
    };
    let Some(standby) = sleep.whole_standby() else {
        return Ok(());
    };
    let pending = moving(tx, instance.id)?;
    if pending
        .as_ref()
        .is_some_and(|record| record.state != State::Placing)
    {
        return Ok(());
    }

    let record = match pending {
        Some(record) => record,
        None => insert(tx, instance, RequestId::new(), None, None)?,
    };
    update_relocation(
        tx,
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
    match workloads::owner(connection, instance.id)? {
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
        || pools::owning_member(connection, instance.id)?.is_some()
        || functions::owning_runner(connection, instance.id)?.is_some()
        || records::exists(connection, TRIED, params![instance.id, cause])?
    {
        return Ok(false);
    }

    match check_movable(connection, instance) {
        Ok(()) => Ok(true),
        Err(error) if error.is_infrastructure() => Err(error),
        Err(_) => Ok(false),
    }
}

// Whether a drain still has to move this instance.
pub(crate) fn drain_pending(
    connection: &Connection,
    instance: &Instance,
    drain: RequestId,
) -> Result<bool> {
    Ok(moving(connection, instance.id)?.is_some() || untried(connection, instance, drain)?)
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
    // The sandboxes and replicas that draining workers still have to move, with
    // the drain that moves each; a workload's replicas move only as far as its
    // disruption budget allows. Those that sleep come last, since nobody waits
    // for them.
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
                if moving(&self.connection, instance.id)?.is_some()
                    || !untried(&self.connection, &instance, policy.request_id)?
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

        moves.sort_by_key(|(_, instance)| instance.desired != DesiredState::Running);
        Ok(moves)
    }

    // Accepts a move of a sandbox on a worker. Nothing happens to the sandbox
    // before the move has found another worker for it.
    pub fn create_relocation(
        &mut self,
        target: impl Into<Target<InstanceId>>,
        request: &MoveRequest,
        cause: Option<RequestId>,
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

        if moving(&tx, instance.id)?.is_some() {
            return Err(StoreError::busy("the sandbox is already moving"));
        }

        check_movable(&tx, &instance)?;
        // A replica that is down already, with its worker or asleep, takes
        // nothing from the budget.
        if let Some(workload) = workloads::owner(&tx, instance.id)?
            && instance.desired == DesiredState::Running
            && !failure::lost(&tx, instance.worker)?
            && !request.force
        {
            budget::admit(&tx, &workload, &instance)?;
        }

        let record = insert(&tx, &instance, request.request_id, request.node, cause)?;
        tx.commit()?;
        Ok(record)
    }

    // Standalone sandboxes with volumes and a restart policy, durable
    // sandboxes with volumes, and service replicas with volumes, whose worker
    // was lost, that aren't pinned to it, and that no move has tried to bring
    // back, with the loss each is for.
    pub fn recovery_moves(&self) -> Result<Vec<(RequestId, Instance)>> {
        let mut found = Vec::new();
        for worker in self.list_lost_workers()? {
            let instances: Vec<Instance> =
                records::list(&self.connection, ON_WORKER, [worker.node])?;
            for instance in instances {
                let service = workloads::owner(&self.connection, instance.id)?.is_some();
                let durable = durables::holds(&self.connection, &instance)?;
                if instance.spec.mounts.is_empty()
                    || !service && !durable && instance.spec.restart.is_never()
                    || instance.desired == DesiredState::Absent
                    || !matches!(instance.observed, ObservedState::Failed { .. })
                    || moving(&self.connection, instance.id)?.is_some()
                    || !untried(&self.connection, &instance, worker.request_id)?
                {
                    continue;
                }

                found.push((worker.request_id, instance));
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

        update_relocation(&tx, next)?;
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
