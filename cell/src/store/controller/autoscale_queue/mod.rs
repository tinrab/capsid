use cell_model::{
    DesiredState, ObservedState, RequestId, WorkloadId,
    autoscale::{
        Control, Decision, Mode, Source,
        queue::{Authority, Mutation, Observation, Operation, Phase, Report, Retirement, State},
    },
    publication::PublicationTarget,
    time::BootTime,
    workload::{Lifecycle, MAX_REPLICAS, Workload},
};
use rusqlite::{Connection, Transaction, params};

use super::{
    ControllerStore, StoreError, autoscale, find_instance,
    receipts::{self, RequestKind},
    records, workloads,
};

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
        .ok_or_else(|| StoreError::Conflict("service has no autoscale policy".into()))?;
    if workload.state != Lifecycle::Active || !matches!(control.policy.source, Source::Queue { .. })
    {
        return Err(StoreError::Conflict(
            "queue reporting requires an active local queue service".into(),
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
        return Err(StoreError::Conflict(
            "resolve the outstanding worker retirement before changing reporter authority".into(),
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
            == cell_model::workload::State::Bound {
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
        .ok_or_else(|| StoreError::Conflict("no worker retirement is retained".into()))?;
    if retirement.id != id || retirement.authority != *authority || retirement.target != *target {
        return Err(StoreError::Conflict(
            "worker acknowledgement does not own the selected retirement attempt".into(),
        ));
    }
    Ok(retirement)
}

fn replayed_mutation(
    connection: &Connection,
    target: &str,
    mutation: &Mutation,
) -> Result<Option<State>, StoreError> {
    match receipts::get::<workloads::Request>(
        connection,
        RequestKind::Workload,
        mutation.request_id,
    )? {
        Some(workloads::Request::Queue {
            target: original,
            workload,
            operation,
            result,
        }) if *operation == mutation.operation
            && (target == original || target == workload.to_string()) =>
        {
            Ok(Some(*result))
        }
        Some(_) => Err(StoreError::Conflict(
            "request ID already belongs to a different queue operation or target".into(),
        )),
        None => Ok(None),
    }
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
                    return Err(StoreError::Conflict(
                        "reporter already registered; explicitly replace its authority".into(),
                    ));
                }
                Operation::Replace { expected, .. }
                    if state.authority.as_ref() != Some(expected) =>
                {
                    return Err(StoreError::Conflict(
                        "reporter replacement has stale authority".into(),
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
                return Err(StoreError::Conflict(
                    "reporter revocation has stale authority".into(),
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
                    return Err(StoreError::Conflict(
                        "retirement is not awaiting cancellation acknowledgement".into(),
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
        return Err(StoreError::Conflict(
            "idle acknowledgement has stale policy or worker authority".into(),
        ));
    }

    let operation = selected(state, retirement, authority, target)?;
    if operation.workload_generation != workload.generation
        || operation.policy_generation != control.generation
    {
        return Err(StoreError::Conflict(
            "idle acknowledgement was superseded by workload changes".into(),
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
            return Err(StoreError::Conflict(
                "retirement no longer accepts an idle acknowledgement".into(),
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
        .ok_or_else(|| StoreError::Conflict("retirement identity is not current".into()))?;
    match operation.phase {
        Phase::Quiescing { .. } | Phase::Idle => {
            operation.phase = Phase::Cancelling {
                reason: "operator cancellation".into(),
            };
        }
        Phase::Cancelling { .. } | Phase::Cancelled => {}
        _ => {
            return Err(StoreError::Conflict(
                "accepted worker termination cannot be cancelled".into(),
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub(crate) fn reconcile_queue_retirements(&mut self, now: &BootTime) -> Result<(), StoreError> {
        let pending: Vec<WorkloadId> = records::values(&self.connection, PENDING, [])?;
        for id in pending {
            let workload = self.find_workload(id)?;
            let control = self.get_autoscale(workload.id)?;
            self.reconcile_queue_retirement(&workload, control.as_ref(), now)?;
        }
        Ok(())
    }

    pub(crate) fn cancel_queue_retirement(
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
        if let Some(state) = replayed_mutation(&tx, target, mutation)? {
            return Ok(state);
        }

        let workload = workloads::find(&tx, target)?;
        let mut state = state(&tx, workload.id)?;
        apply(&tx, &workload, &mut state, &mutation.operation, now)?;
        put(&tx, workload.id, &state)?;
        receipts::insert(
            &tx,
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
        let workload = workloads::find(&tx, target)?;
        let control = queue_control(&tx, &workload)?;
        let mut state = state(&tx, workload.id)?;
        if state.authority.as_ref() != Some(&report.authority)
            || report.authority.policy_generation != control.generation
            || control.mode != Mode::Active
        {
            return Err(StoreError::Conflict(
                "queue report has stale or paused policy authority".into(),
            ));
        }

        if let Some(old) = &state.observation {
            if report.sequence == old.report.sequence && *report == old.report {
                return Ok(state);
            }
            if report.sequence <= old.report.sequence {
                return Err(StoreError::Conflict(
                    "queue report sequence is reordered or conflicts with its original payload"
                        .into(),
                ));
            }
        }

        let Source::Queue {
            capacity_per_replica,
            ..
        } = control.policy.source
        else {
            return Err(StoreError::Conflict(
                "queue demand source is no longer selected".into(),
            ));
        };
        if report.sequence == 0
            || report.queued > 1_000_000_000_000
            || report.workers.len() > usize::from(MAX_REPLICAS)
            || (report.queued == 0) != report.oldest_waiting_ms.is_none()
        {
            return Err(StoreError::Conflict(
                "invalid queue sequence, count, worker bound, or oldest waiting age".into(),
            ));
        }

        let mut active = 0_u64;
        for (index, worker) in report.workers.iter().enumerate() {
            if worker.active > capacity_per_replica
                || report.workers[..index]
                    .iter()
                    .any(|old| old.target.instance == worker.target.instance)
            {
                return Err(StoreError::Conflict(
                    "queue report includes duplicate or over-capacity worker activity".into(),
                ));
            }

            if !current_target(&tx, &workload, &worker.target)? {
                return Err(StoreError::Conflict("queue report includes a stale worker attempt; inspect current workers before reporting again".into()));
            }

            active += u64::from(worker.active);
            if worker.active != 0
                && state.retirement.as_ref().is_some_and(|operation| {
                    operation.target == worker.target
                        && matches!(operation.phase, Phase::Idle | Phase::Retiring { .. })
                })
            {
                return Err(StoreError::Conflict(
                    "idle-acknowledged worker cannot hold or claim more tasks".into(),
                ));
            }
        }

        if active != report.active {
            return Err(StoreError::Conflict(
                "queue active count does not equal current worker activity".into(),
            ));
        }

        let observer = control.observer.ok_or_else(|| {
            StoreError::Conflict("controller has not started observing this policy".into())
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

    pub(crate) fn begin_queue_retirement(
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
            return Err(StoreError::Conflict(
                "retirement proposal has stale ownership".into(),
            ));
        }

        let Source::Queue {
            idle_timeout_ms, ..
        } = owner.policy.source
        else {
            return Err(StoreError::Conflict("queue policy changed".into()));
        };
        let mut state = state(&tx, current.id)?;
        no_barrier(&state)?;
        let authority = state
            .authority
            .clone()
            .filter(|authority| authority.policy_generation == owner.generation)
            .ok_or_else(|| StoreError::Conflict("retirement has no current reporter".into()))?;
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

    pub(crate) fn reconcile_queue_retirement(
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
        .ok_or_else(|| StoreError::Conflict("queue scale-down has no idle retirement".into()))?;
    if operation.phase != Phase::Idle
        || operation.policy_generation != control.generation
        || operation.workload_generation != workload.generation
        || state.authority.as_ref() != Some(&operation.authority)
    {
        return Err(StoreError::Conflict(
            "queue scale-down has no current acknowledged idle attempt".into(),
        ));
    }

    workloads::retire_selected(tx, workload, &operation.target)?;
    operation.phase = Phase::Retiring {
        decision: decision.request_id,
    };
    put(tx, workload.id, &state)
}

#[cfg(test)]
mod tests;
