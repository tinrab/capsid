use capsid_model::{
    AttemptId, DesiredState, InstanceId, OperationKind,
    restart::{Control, Decision, Origin, Phase, Plan, decision},
    time::BootTime,
};
use capsid_placement::Candidate;

use crate::controller::{
    ControllerStore, StoreError, placement, put_instance, request_in_transaction,
};

impl ControllerStore {
    pub fn observe_restart(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        expected: &Control,
        control: Control,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let mut instance = super::find_instance(&tx, id)?;
        if instance.attempt != attempt
            || instance.desired == DesiredState::Absent
            || &instance.restart != expected
        {
            return Ok(false);
        }

        if instance.restart != control {
            instance.restart = control;
            put_instance(&tx, &instance)?;
        }

        tx.commit()?;
        Ok(true)
    }

    pub fn quiesce_restart(&mut self, id: InstanceId, plan: &Plan) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let instance = super::find_instance(&tx, id)?;
        if instance.attempt == plan.attempt
            && matches!(&instance.restart.phase, Phase::Backoff { plan: current, .. } if current.as_ref() == plan)
            && instance.desired != DesiredState::Absent
        {
            request_in_transaction(
                &tx,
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
        now: &BootTime,
        candidates: &[Candidate],
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let instance = super::find_instance(&tx, id)?;
        if decision(instance.spec.restart, &plan.previous) != Decision::Retry {
            return Err(StoreError::conflict(
                "restart policy does not permit this recorded outcome",
            ));
        }

        if instance.attempt != plan.attempt
            || instance.desired == DesiredState::Absent
            || !matches!(&instance.restart.phase, Phase::Backoff { plan: current, .. } if current.as_ref() == plan)
            || !plan.not_before.reached_by(now)
        {
            return Ok(false);
        }

        let mut moved = None;
        if let Some(node) = instance.worker {
            // Never two executions of one replica: the worker must have reported
            // the previous attempt terminated and its resources released.
            if !super::dispatch::terminated(&tx, &instance)? {
                return Ok(false);
            }

            let target = placement::admit_restart(&tx, &instance, candidates)?;
            super::drain::admit(&tx, target)?;
            super::failure::admit(&tx, target)?;
            moved = (target != node).then_some(target);
        }

        request_in_transaction(
            &tx,
            id,
            plan.start_request,
            OperationKind::Start,
            Origin::Policy {
                previous: &plan.previous,
            },
        )?;
        if let Some(target) = moved {
            super::dispatch::rehome(&tx, id, target)?;
        }

        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
