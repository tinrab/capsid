use capsid_model::{
    DesiredState, ObservedState, ProjectId, RequestId, WorkloadId,
    autoscale::{
        Control, Decision, Mode, Source,
        queue::{Authority, Mutation, Observation, Operation, Phase, Report, Retirement, State},
    },
    publication::PublicationTarget,
    time::BootTime,
    workload::{Lifecycle, MAX_REPLICAS, Workload},
};
use rusqlite::{Connection, params};

use crate::controller::{
    ControllerStore, StoreError, autoscale, find_instance,
    receipts::{self, RequestKind},
    records, workloads,
};
use crate::authority::Transaction;

const PUT: &str = "
    INSERT INTO autoscale_queues (workload, record) VALUES (?1, ?2)
    ON CONFLICT(workload) DO UPDATE SET record = excluded.record";

const PENDING: &str = "
    SELECT workload FROM autoscale_queues
    WHERE json_extract(record, '$.retirement.phase.kind')
        IN ('quiescing', 'idle', 'cancelling', 'retiring')
    ORDER BY workload";

fn state(connection: &Connection, id: WorkloadId) -> Result<State, StoreError> {
    Ok(records::get(
        connection,
        "SELECT record FROM autoscale_queues WHERE workload = ?1",
        [id],
    )?
    .unwrap_or_default())
}

fn put(connection: &Connection, id: WorkloadId, state: &State) -> Result<(), StoreError> {
    connection.execute(PUT, params![id, records::encode(state)?])?;
    Ok(())
}

pub(crate) fn supersede(
    connection: &Connection,
    id: WorkloadId,
    reason: &str,
) -> Result<(), StoreError> {
    let mut state = state(connection, id)?;
    if let Some(retirement) = &mut state.retirement
        && matches!(retirement.phase, Phase::Quiescing { .. } | Phase::Idle)
    {
        retirement.phase = Phase::Cancelling {
            reason: reason.into(),
        };
        put(connection, id, &state)?;
    }
    Ok(())
}

fn queue_control(connection: &Connection, workload: &Workload) -> Result<Control, StoreError> {
    let control = autoscale::get(connection, workload.id)?
        .ok_or_else(|| StoreError::conflict("service has no autoscale policy"))?;
    if workload.state != Lifecycle::Active || !matches!(control.policy.source, Source::Queue { .. })
    {
        return Err(StoreError::conflict(
            "queue reporting requires an active local queue service",
        ));
    }
    Ok(control)
}

fn no_barrier(state: &State) -> Result<(), StoreError> {
    if state
        .retirement
        .as_ref()
        .is_some_and(|retirement| !retirement.phase.terminal())
    {
        return Err(StoreError::conflict(
            "resolve the outstanding worker retirement before changing reporter authority",
        ));
    }
    Ok(())
}

fn current_target(
    connection: &Connection,
    workload: &Workload,
    target: &PublicationTarget,
) -> Result<bool, StoreError> {
    if !workload.replicas.iter().any(|replica| {
        replica.state
            == capsid_model::workload::State::Bound {
                instance: target.instance,
            }
            && replica.revision == target.revision
    }) {
        return Ok(false);
    }

    let instance = find_instance(connection, target.instance)?;
    Ok(instance.attempt == target.attempt && instance.desired == DesiredState::Running)
}

fn selected<'a>(
    state: &'a mut State,
    id: RequestId,
    authority: &Authority,
    target: &PublicationTarget,
) -> Result<&'a mut Retirement, StoreError> {
    let retirement = state
        .retirement
        .as_mut()
        .ok_or_else(|| StoreError::conflict("no worker retirement is retained"))?;
    if retirement.id != id || retirement.authority != *authority || retirement.target != *target {
        return Err(StoreError::conflict(
            "worker acknowledgement does not own the selected retirement attempt",
        ));
    }
    Ok(retirement)
}

fn replayed_mutation(
    connection: &Connection,
    project: Option<ProjectId>,
    target: &str,
    mutation: &Mutation,
) -> Result<Option<State>, StoreError> {
    receipts::replay(
        connection,
        project,
        RequestKind::Workload,
        mutation.request_id,
        |old: workloads::Request| match old {
            workloads::Request::Queue {
                target: original,
                workload,
                operation,
                result,
            } if *operation == mutation.operation
                && (target == original || target == workload.to_string()) =>
            {
                Some(*result)
            }
            _ => None,
        },
    )
}

fn apply(
    connection: &Connection,
    workload: &Workload,
    state: &mut State,
    operation: &Operation,
    now: &BootTime,
) -> Result<(), StoreError> {
    match operation {
        Operation::Register { reporter } | Operation::Replace { reporter, .. } => {
            let control = queue_control(connection, workload)?;
            no_barrier(state)?;
            match operation {
                Operation::Register { .. } if state.authority.is_some() => {
                    return Err(StoreError::conflict(
                        "reporter already registered; explicitly replace its authority",
                    ));
                }
                Operation::Replace { expected, .. }
                    if state.authority.as_ref() != Some(expected) =>
                {
                    return Err(StoreError::conflict(
                        "reporter replacement has stale authority",
                    ));
                }
                _ => {}
            }

            state.authority = Some(Authority {
                reporter: *reporter,
                epoch: uuid::Uuid::new_v4(),
                policy_generation: control.generation,
            });
            state.observation = None;
        }
        Operation::Revoke { expected } => {
            no_barrier(state)?;
            if state.authority.as_ref() != Some(expected) {
                return Err(StoreError::conflict(
                    "reporter revocation has stale authority",
                ));
            }

            state.authority = None;
            state.observation = None;
        }
        Operation::AcknowledgeIdle {
            authority,
            retirement,
            target,
        } => acknowledge_idle(
            connection,
            workload,
            state,
            *retirement,
            authority,
            target,
            now,
        )?,
        Operation::Cancel { retirement } => cancel(state, *retirement)?,
        Operation::AcknowledgeCancellation {
            authority,
            retirement,
            target,
        } => {
            let operation = selected(state, *retirement, authority, target)?;
            match operation.phase {
                Phase::Cancelling { .. } => operation.phase = Phase::Cancelled,
                Phase::Cancelled => {}
                _ => {
                    return Err(StoreError::conflict(
                        "retirement is not awaiting cancellation acknowledgement",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn acknowledge_idle(
    connection: &Connection,
    workload: &Workload,
    state: &mut State,
    retirement: RequestId,
    authority: &Authority,
    target: &PublicationTarget,
    now: &BootTime,
) -> Result<(), StoreError> {
    let control = queue_control(connection, workload)?;
    if control.mode != Mode::Active
        || authority.policy_generation != control.generation
        || state.authority.as_ref() != Some(authority)
        || !current_target(connection, workload, target)?
    {
        return Err(StoreError::conflict(
            "idle acknowledgement has stale policy or worker authority",
        ));
    }

    let operation = selected(state, retirement, authority, target)?;
    if operation.workload_generation != workload.generation
        || operation.policy_generation != control.generation
    {
        return Err(StoreError::conflict(
            "idle acknowledgement was superseded by workload changes",
        ));
    }

    match &operation.phase {
        Phase::Quiescing { deadline }
            if deadline.boot_id == now.boot_id && !deadline.reached_by(now) =>
        {
            operation.phase = Phase::Idle;
        }
        Phase::Idle => {}
        _ => {
            return Err(StoreError::conflict(
                "retirement no longer accepts an idle acknowledgement",
            ));
        }
    }
    Ok(())
}

fn cancel(state: &mut State, retirement: RequestId) -> Result<(), StoreError> {
    let operation = state
        .retirement
        .as_mut()
        .filter(|operation| operation.id == retirement)
        .ok_or_else(|| StoreError::conflict("retirement identity is not current"))?;
    match operation.phase {
        Phase::Quiescing { .. } | Phase::Idle => {
            operation.phase = Phase::Cancelling {
                reason: "operator cancellation".into(),
            };
        }
        Phase::Cancelling { .. } | Phase::Cancelled => {}
        _ => {
            return Err(StoreError::conflict(
                "accepted worker termination cannot be cancelled",
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub fn reconcile_queue_retirements(&mut self, now: &BootTime) -> Result<(), StoreError> {
        let pending: Vec<WorkloadId> = records::values(&self.connection, PENDING, [])?;
        for id in pending {
            let workload = self.find_workload(id)?;
            let control = self.get_autoscale(workload.id)?;
            self.reconcile_queue_retirement(&workload, control.as_ref(), now)?;
        }
        Ok(())
    }

    pub fn cancel_queue_retirement(
        &mut self,
        workload: WorkloadId,
        reason: &str,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        supersede(&tx, workload, reason)?;
        tx.commit()?;
        Ok(())
    }

    pub fn autoscale_queue(&self, workload: WorkloadId) -> Result<State, StoreError> {
        state(&self.connection, workload)
    }

    pub fn put_autoscale_queue(
        &mut self,
        target: &str,
        mutation: &Mutation,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self.connection.write()?;
        if let Some(state) = replayed_mutation(&tx, self.scope, target, mutation)? {
            return Ok(state);
        }

        let workload = workloads::find(&tx, self.scope, target)?;
        let mut state = state(&tx, workload.id)?;
        apply(&tx, &workload, &mut state, &mutation.operation, now)?;
        put(&tx, workload.id, &state)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            mutation.request_id,
            &workloads::Request::Queue {
                target: target.into(),
                workload: workload.id,
                operation: Box::new(mutation.operation.clone()),
                result: Box::new(state.clone()),
            },
        )?;
        tx.commit()?;
        Ok(state)
    }

    pub fn report_autoscale_queue(
        &mut self,
        target: &str,
        report: &Report,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self.connection.write()?;
        let workload = workloads::find(&tx, self.scope, target)?;
        let control = queue_control(&tx, &workload)?;
        let mut state = state(&tx, workload.id)?;
        if state.authority.as_ref() != Some(&report.authority)
            || report.authority.policy_generation != control.generation
            || control.mode != Mode::Active
        {
            return Err(StoreError::conflict(
                "queue report has stale or paused policy authority",
            ));
        }

        if let Some(old) = &state.observation {
            if report.sequence == old.report.sequence && *report == old.report {
                return Ok(state);
            }
            if report.sequence <= old.report.sequence {
                return Err(StoreError::conflict(
                    "queue report sequence is reordered or conflicts with its original payload",
                ));
            }
        }

        let Source::Queue {
            capacity_per_replica,
            ..
        } = control.policy.source
        else {
            return Err(StoreError::conflict(
                "queue demand source is no longer selected",
            ));
        };
        if report.sequence == 0
            || report.queued > 1_000_000_000_000
            || report.workers.len() > usize::from(MAX_REPLICAS)
            || (report.queued == 0) != report.oldest_waiting_ms.is_none()
        {
            return Err(StoreError::invalid(
                "invalid queue sequence, count, worker bound, or oldest waiting age",
            ));
        }

        check_workers(&tx, &workload, &state, report, capacity_per_replica)?;
        let observer = control.observer.ok_or_else(|| {
            StoreError::conflict("controller has not started observing this policy")
        })?;
        state.observation = Some(Observation {
            report: report.clone(),
            received_at: now.clone(),
            observer,
        });
        put(&tx, workload.id, &state)?;
        tx.commit()?;
        Ok(state)
    }

    pub fn begin_queue_retirement(
        &mut self,
        control: &Control,
        workload: &Workload,
        target: &PublicationTarget,
        now: &BootTime,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let current = workloads::find_by_id(&tx, workload.id)?;
        let owner = queue_control(&tx, &current)?;
        if owner.generation != control.generation
            || current.generation != workload.generation
            || owner.mode != Mode::Active
            || current.desired_replicas <= owner.policy.min_replicas
            || !current_target(&tx, &current, target)?
        {
            return Err(StoreError::conflict(
                "retirement proposal has stale ownership",
            ));
        }

        let Source::Queue {
            idle_timeout_ms, ..
        } = owner.policy.source
        else {
            return Err(StoreError::conflict("queue policy changed"));
        };
        let mut state = state(&tx, current.id)?;
        no_barrier(&state)?;
        let authority = state
            .authority
            .clone()
            .filter(|authority| authority.policy_generation == owner.generation)
            .ok_or_else(|| StoreError::conflict("retirement has no current reporter"))?;
        state.retirement = Some(Retirement {
            id: RequestId::new(),
            target: target.clone(),
            policy_generation: owner.generation,
            workload_generation: current.generation,
            authority,
            phase: Phase::Quiescing {
                deadline: now.after(idle_timeout_ms),
            },
        });
        put(&tx, current.id, &state)?;
        tx.commit()?;
        Ok(())
    }

    pub fn reconcile_queue_retirement(
        &mut self,
        workload: &Workload,
        control: Option<&Control>,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self.connection.write()?;
        let mut state = state(&tx, workload.id)?;
        let old = state.clone();
        if let Some(operation) = &mut state.retirement {
            match &operation.phase {
                Phase::Quiescing { deadline }
                    if deadline.boot_id != now.boot_id || deadline.reached_by(now) =>
                {
                    operation.phase = Phase::Cancelling {
                        reason: "idle acknowledgement deadline expired; worker preserved".into(),
                    }
                }
                Phase::Quiescing { .. } | Phase::Idle
                    if operation.workload_generation != workload.generation
                        || control.is_none_or(|control| {
                            operation.policy_generation != control.generation
                                || control.mode != Mode::Active
                        })
                        || workload.state != Lifecycle::Active
                        || !current_target(&tx, workload, &operation.target)? =>
                {
                    operation.phase = Phase::Cancelling {
                        reason: "retirement superseded by policy or worker ownership".into(),
                    }
                }
                Phase::Retiring { .. } => {
                    let instance = find_instance(&tx, operation.target.instance)?;
                    if instance.attempt != operation.target.attempt
                        || instance.observed == ObservedState::Removed
                    {
                        operation.phase = Phase::Completed;
                    }
                }
                _ => {}
            }
            if matches!(
                operation.phase,
                Phase::Quiescing { .. } | Phase::Idle | Phase::Cancelling { .. }
            ) {
                let instance = find_instance(&tx, operation.target.instance)?;
                if instance.attempt != operation.target.attempt
                    || matches!(
                        instance.observed,
                        ObservedState::Stopped { .. }
                            | ObservedState::Failed { .. }
                            | ObservedState::Removed
                    )
                {
                    operation.phase = Phase::Cancelled;
                }
            }
        }

        if state != old {
            put(&tx, workload.id, &state)?;
        }

        tx.commit()?;
        Ok(state)
    }
}

pub(crate) fn commit_retirement(
    tx: &Transaction<'_>,
    workload: &mut Workload,
    control: &Control,
    decision: &Decision,
) -> Result<(), StoreError> {
    let mut state = state(tx, workload.id)?;
    let operation = state
        .retirement
        .as_mut()
        .ok_or_else(|| StoreError::conflict("queue scale-down has no idle retirement"))?;
    if operation.phase != Phase::Idle
        || operation.policy_generation != control.generation
        || operation.workload_generation != workload.generation
        || state.authority.as_ref() != Some(&operation.authority)
    {
        return Err(StoreError::conflict(
            "queue scale-down has no current acknowledged idle attempt",
        ));
    }

    workloads::retire_selected(tx, workload, &operation.target)?;
    operation.phase = Phase::Retiring {
        decision: decision.request_id,
    };
    put(tx, workload.id, &state)
}

fn check_workers(
    connection: &Connection,
    workload: &Workload,
    state: &State,
    report: &Report,
    capacity_per_replica: u32,
) -> Result<(), StoreError> {
    let mut active = 0_u64;
    for (index, worker) in report.workers.iter().enumerate() {
        if worker.active > capacity_per_replica
            || report.workers[..index]
                .iter()
                .any(|old| old.target.instance == worker.target.instance)
        {
            return Err(StoreError::conflict(
                "queue report includes duplicate or over-capacity worker activity",
            ));
        }

        if !current_target(connection, workload, &worker.target)? {
            return Err(StoreError::conflict(
                "queue report includes a stale worker attempt; inspect current workers before reporting again",
            ));
        }

        active += u64::from(worker.active);
        if worker.active != 0
            && state.retirement.as_ref().is_some_and(|operation| {
                operation.target == worker.target
                    && matches!(operation.phase, Phase::Idle | Phase::Retiring { .. })
            })
        {
            return Err(StoreError::conflict(
                "idle-acknowledged worker cannot hold or claim more tasks",
            ));
        }
    }

    if active != report.active {
        return Err(StoreError::conflict(
            "queue active count does not equal current worker activity",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
