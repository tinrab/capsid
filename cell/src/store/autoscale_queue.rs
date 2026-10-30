//! One authoritative queue reporter and durable, attempt-fenced idle retirement.

use rusqlite::{Connection, OptionalExtension as _, Transaction, TransactionBehavior, params};

use super::{ControllerStore, StoreError, autoscale, workloads};
use crate::{
    autoscale::{
        Control, Decision, Mode, Source,
        queue::{Authority, Mutation, Observation, Operation, Phase, Report, Retirement, State},
    },
    domain::{DesiredState, ObservedState, RequestId, WorkloadId},
    restart::BootTime,
    workload::{Lifecycle, MAX_REPLICAS, PublicationTarget, Workload},
};

fn conflict(message: &str) -> StoreError {
    StoreError::Conflict(message.into())
}

fn read(connection: &Connection, id: WorkloadId) -> Result<State, StoreError> {
    connection
        .query_row(
            "SELECT record FROM autoscale_queues WHERE workload=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
        .map(Option::unwrap_or_default)
}

fn save(connection: &Connection, id: WorkloadId, state: &State) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO autoscale_queues(workload,record) VALUES(?1,?2) ON
        CONFLICT(workload) DO UPDATE SET record=excluded.record",
        params![id.to_string(), serde_json::to_string(state)?],
    )?;
    Ok(())
}

pub(super) fn supersede(
    connection: &Connection,
    id: WorkloadId,
    reason: &str,
) -> Result<(), StoreError> {
    let mut state = read(connection, id)?;
    if let Some(retirement) = &mut state.retirement
        && matches!(retirement.phase, Phase::Quiescing { .. } | Phase::Idle)
    {
        retirement.phase = Phase::Cancelling {
            reason: reason.into(),
        };
        save(connection, id, &state)?;
    }
    Ok(())
}

fn queue_control(connection: &Connection, workload: &Workload) -> Result<Control, StoreError> {
    let control = autoscale::read(connection, workload.id)?
        .ok_or_else(|| conflict("service has no autoscale policy"))?;
    if workload.state != Lifecycle::Active || !matches!(control.policy.source, Source::Queue { .. })
    {
        return Err(conflict(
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
        return Err(conflict(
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
            == crate::workload::State::Bound {
                instance: target.instance,
            }
            && replica.revision == target.revision
    }) {
        return Ok(false);
    }
    let instance = super::find_instance(connection, target.instance)?;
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
        .ok_or_else(|| conflict("no worker retirement is retained"))?;
    if retirement.id != id || retirement.authority != *authority || retirement.target != *target {
        return Err(conflict(
            "worker acknowledgement does not own the selected retirement attempt",
        ));
    }
    Ok(retirement)
}

impl ControllerStore {
    pub(crate) fn reconcile_queue_retirements(&mut self, now: &BootTime) -> Result<(), StoreError> {
        let pending = self
            .connection
            .prepare(
                "SELECT workload FROM autoscale_queues WHERE
            json_extract(record,'$.retirement.phase.kind') IN
            ('quiescing','idle','cancelling','retiring') ORDER BY workload",
            )?
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        for target in pending {
            let workload = self.workload(&target)?;
            let control = self.autoscale(workload.id)?;
            self.reconcile_queue_retirement(&workload, control.as_ref(), now)?;
        }
        Ok(())
    }
    pub(crate) fn cancel_queue_retirement(
        &mut self,
        workload: WorkloadId,
        reason: &str,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        supersede(&tx, workload, reason)?;
        tx.commit()?;
        Ok(())
    }
    /// Inspect reporter ownership and retained retirement, including after policy removal.
    pub fn autoscale_queue(&self, workload: WorkloadId) -> Result<State, StoreError> {
        read(&self.connection, workload)
    }

    /// Register, replace, revoke, or acknowledge one durable worker-control operation.
    pub fn mutate_autoscale_queue(
        &mut self,
        target: &str,
        mutation: &Mutation,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = workloads::request(&tx, mutation.request_id)? {
            return match old {
                workloads::Request::Queue {
                    target: original,
                    workload,
                    operation,
                    result,
                } if *operation == mutation.operation
                    && (target == original || target == workload.to_string()) =>
                {
                    Ok(*result)
                }
                _ => Err(conflict(
                    "request ID already belongs to a different queue operation or target",
                )),
            };
        }
        let workload = workloads::find(&tx, target)?;
        let mut state = read(&tx, workload.id)?;
        match &mutation.operation {
            Operation::Register { reporter } | Operation::Replace { reporter, .. } => {
                let control = queue_control(&tx, &workload)?;
                no_barrier(&state)?;
                match &mutation.operation {
                    Operation::Register { .. } if state.authority.is_some() => {
                        return Err(conflict(
                            "reporter already registered; explicitly replace its authority",
                        ));
                    }
                    Operation::Replace { expected, .. }
                        if state.authority.as_ref() != Some(expected) =>
                    {
                        return Err(conflict("reporter replacement has stale authority"));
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
                no_barrier(&state)?;
                if state.authority.as_ref() != Some(expected) {
                    return Err(conflict("reporter revocation has stale authority"));
                }
                state.authority = None;
                state.observation = None;
            }
            Operation::AcknowledgeIdle {
                authority,
                retirement,
                target,
            } => {
                let control = queue_control(&tx, &workload)?;
                if control.mode != Mode::Active
                    || authority.policy_generation != control.generation
                    || state.authority.as_ref() != Some(authority)
                    || !current_target(&tx, &workload, target)?
                {
                    return Err(conflict(
                        "idle acknowledgement has stale policy or worker authority",
                    ));
                }
                let operation = selected(&mut state, *retirement, authority, target)?;
                if operation.workload_generation != workload.generation
                    || operation.policy_generation != control.generation
                {
                    return Err(conflict(
                        "idle acknowledgement was superseded by workload changes",
                    ));
                }
                match &operation.phase {
                    Phase::Quiescing { deadline }
                        if deadline.boot_id == now.boot_id && !deadline.reached_by(now) =>
                    {
                        operation.phase = Phase::Idle
                    }
                    Phase::Idle => {}
                    _ => {
                        return Err(conflict(
                            "retirement no longer accepts an idle acknowledgement",
                        ));
                    }
                }
            }
            Operation::Cancel { retirement } => {
                let operation = state
                    .retirement
                    .as_mut()
                    .filter(|operation| operation.id == *retirement)
                    .ok_or_else(|| conflict("retirement identity is not current"))?;
                match operation.phase {
                    Phase::Quiescing { .. } | Phase::Idle => {
                        operation.phase = Phase::Cancelling {
                            reason: "operator cancellation".into(),
                        }
                    }
                    Phase::Cancelling { .. } | Phase::Cancelled => {}
                    _ => return Err(conflict("accepted worker termination cannot be cancelled")),
                }
            }
            Operation::AcknowledgeCancellation {
                authority,
                retirement,
                target,
            } => {
                let operation = selected(&mut state, *retirement, authority, target)?;
                match operation.phase {
                    Phase::Cancelling { .. } => operation.phase = Phase::Cancelled,
                    Phase::Cancelled => {}
                    _ => {
                        return Err(conflict(
                            "retirement is not awaiting cancellation acknowledgement",
                        ));
                    }
                }
            }
        }
        save(&tx, workload.id, &state)?;
        tx.execute(
            "INSERT INTO requests(kind,request,record) VALUES('workload',?1,?2)",
            params![
                mutation.request_id.to_string(),
                serde_json::to_string(&workloads::Request::Queue {
                    target: target.into(),
                    workload: workload.id,
                    operation: Box::new(mutation.operation.clone()),
                    result: Box::new(state.clone())
                })?
            ],
        )?;
        tx.commit()?;
        Ok(state)
    }

    /// Accept one complete report, without extending freshness on an identical retry.
    pub fn report_autoscale_queue(
        &mut self,
        target: &str,
        report: &Report,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let workload = workloads::find(&tx, target)?;
        let control = queue_control(&tx, &workload)?;
        let mut state = read(&tx, workload.id)?;
        if state.authority.as_ref() != Some(&report.authority)
            || report.authority.policy_generation != control.generation
            || control.mode != Mode::Active
        {
            return Err(conflict(
                "queue report has stale or paused policy authority",
            ));
        }
        if let Some(old) = &state.observation {
            if report.sequence == old.report.sequence && *report == old.report {
                return Ok(state);
            }
            if report.sequence <= old.report.sequence {
                return Err(conflict(
                    "queue report sequence is reordered or conflicts with its original payload",
                ));
            }
        }
        let Source::Queue {
            capacity_per_replica,
            ..
        } = control.policy.source
        else {
            return Err(conflict("queue demand source is no longer selected"));
        };
        if report.sequence == 0
            || report.queued > 1_000_000_000_000
            || report.workers.len() > usize::from(MAX_REPLICAS)
            || (report.queued == 0) != report.oldest_waiting_ms.is_none()
        {
            return Err(conflict(
                "invalid queue sequence, count, worker bound, or oldest waiting age",
            ));
        }
        let mut active = 0_u64;
        for (index, worker) in report.workers.iter().enumerate() {
            if worker.active > capacity_per_replica
                || report.workers[..index]
                    .iter()
                    .any(|old| old.target.instance == worker.target.instance)
            {
                return Err(conflict(
                    "queue report includes duplicate or over-capacity worker activity",
                ));
            }
            if !current_target(&tx, &workload, &worker.target)? {
                return Err(conflict(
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
                return Err(conflict(
                    "idle-acknowledged worker cannot hold or claim more tasks",
                ));
            }
        }
        if active != report.active {
            return Err(conflict(
                "queue active count does not equal current worker activity",
            ));
        }
        let observer = control
            .observer
            .ok_or_else(|| conflict("controller has not started observing this policy"))?;
        state.observation = Some(Observation {
            report: report.clone(),
            received_at: now.clone(),
            observer,
        });
        save(&tx, workload.id, &state)?;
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
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let current = workloads::find(&tx, &workload.id.to_string())?;
        let owner = queue_control(&tx, &current)?;
        if owner.generation != control.generation
            || current.generation != workload.generation
            || owner.mode != Mode::Active
            || current.desired_replicas <= owner.policy.min_replicas
            || !current_target(&tx, &current, target)?
        {
            return Err(conflict("retirement proposal has stale ownership"));
        }
        let Source::Queue {
            idle_timeout_ms, ..
        } = owner.policy.source
        else {
            return Err(conflict("queue policy changed"));
        };
        let mut state = read(&tx, current.id)?;
        no_barrier(&state)?;
        let authority = state
            .authority
            .clone()
            .filter(|authority| authority.policy_generation == owner.generation)
            .ok_or_else(|| conflict("retirement has no current reporter"))?;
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
        save(&tx, current.id, &state)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn reconcile_queue_retirement(
        &mut self,
        workload: &Workload,
        control: Option<&Control>,
        now: &BootTime,
    ) -> Result<State, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut state = read(&tx, workload.id)?;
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
                    let instance = super::find_instance(&tx, operation.target.instance)?;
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
                let instance = super::find_instance(&tx, operation.target.instance)?;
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
            save(&tx, workload.id, &state)?;
        }
        tx.commit()?;
        Ok(state)
    }
}

#[cfg(test)]
mod tests;

pub(super) fn commit_retirement(
    tx: &Transaction<'_>,
    workload: &mut Workload,
    control: &Control,
    decision: &Decision,
) -> Result<(), StoreError> {
    let mut state = read(tx, workload.id)?;
    let operation = state
        .retirement
        .as_mut()
        .ok_or_else(|| conflict("queue scale-down has no idle retirement"))?;
    if operation.phase != Phase::Idle
        || operation.policy_generation != control.generation
        || operation.workload_generation != workload.generation
        || state.authority.as_ref() != Some(&operation.authority)
    {
        return Err(conflict(
            "queue scale-down has no current acknowledged idle attempt",
        ));
    }
    workloads::retire_selected(tx, workload, &operation.target)?;
    operation.phase = Phase::Retiring {
        decision: decision.request_id,
    };
    save(tx, workload.id, &state)
}
