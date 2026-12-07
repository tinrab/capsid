use capsid_authority::Transaction;
use capsid_database::{Result, StoreError};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, OperationKind, RequestId,
    restart::{Control, Decision, Origin, Phase, Plan, decision},
    time::BootTime,
};
use capsid_placement::Candidate;

use crate::controller::{
    ControllerStore, dispatch,
    instances::{find_instance, request_in_transaction, update_instance},
    placement,
};

impl ControllerStore {
    pub fn observe_restart(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        expected: &Control,
        control: Control,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut instance = find_instance(&tx, id)?;
        if instance.attempt != attempt
            || instance.desired == DesiredState::Absent
            || &instance.restart != expected
        {
            return Ok(false);
        }

        if instance.restart != control {
            instance.restart = control;
            update_instance(&tx, &instance)?;
        }

        tx.commit()?;
        Ok(true)
    }

    pub fn quiesce_restart(&mut self, id: InstanceId, plan: &Plan) -> Result<()> {
        let tx = self.connection.write()?;
        let instance = find_instance(&tx, id)?;
        if instance.attempt == plan.attempt
            && matches!(&instance.restart.phase, Phase::Backoff { plan: current, .. } if current.as_ref() == plan)
            && instance.desired != DesiredState::Absent
        {
            request_in_transaction(
                &tx,
                self.home,
                id,
                plan.stop_request,
                OperationKind::Stop,
                Origin::Policy {
                    previous: &plan.previous,
                },
            )?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn start_restart(
        &mut self,
        id: InstanceId,
        plan: &Plan,
        boot: &BootTime,
        candidates: &[Candidate],
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let instance = find_instance(&tx, id)?;
        if decision(instance.spec.restart, &plan.previous) != Decision::Retry {
            return Err(StoreError::conflict(
                "restart policy does not permit this recorded outcome",
            ));
        }

        if instance.attempt != plan.attempt
            || instance.desired == DesiredState::Absent
            || !matches!(&instance.restart.phase, Phase::Backoff { plan: current, .. } if current.as_ref() == plan)
            || !plan.not_before.reached_by(boot)
        {
            return Ok(false);
        }

        // Never two executions of one replica: the worker must have reported
        // the previous attempt terminated and its resources released.
        if instance.worker.is_some() && !dispatch::terminated(&tx, &instance)? {
            return Ok(false);
        }

        start_again(
            &tx,
            &instance,
            candidates,
            plan.start_request,
            Origin::Policy {
                previous: &plan.previous,
            },
        )?;
        tx.commit()?;
        Ok(true)
    }
}

// Starts a stopped instance again: on its own worker, or on another when that
// worker was lost.
pub(crate) fn start_again(
    tx: &Transaction<'_>,
    instance: &Instance,
    candidates: &[Candidate],
    request: RequestId,
    origin: Origin<'_>,
) -> Result<()> {
    let mut moved = None;
    if let Some(node) = instance.worker {
        let target = placement::admit_restart(tx, instance, candidates)?;
        placement::admit_node(tx, target)?;
        moved = (target != node).then_some(target);
    }

    request_in_transaction(tx, None, instance.id, request, OperationKind::Start, origin)?;
    if let Some(target) = moved {
        dispatch::rehome(tx, instance.id, target)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
