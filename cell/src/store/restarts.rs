//! Retry decisions and manual lifecycle intent share one controller transaction.

use rusqlite::{TransactionBehavior, params};

use super::{ControllerStore, StoreError, request_in_transaction};
use crate::{
    domain::{AttemptId, DesiredState, InstanceId, OperationKind},
    placement::{self, Candidate},
    restart::{BootTime, Control, Decision, Origin, Phase, Plan, decision},
};

impl ControllerStore {
    /// Compare and save retry progress without reviving a manual stop or removal.
    pub(crate) fn observe_restart(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        expected: &Control,
        control: Control,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut instance = super::find_instance(&tx, id)?;
        if instance.attempt != attempt
            || instance.desired == DesiredState::Absent
            || &instance.restart != expected
        {
            return Ok(false);
        }
        if instance.restart != control {
            instance.restart = control;
            tx.execute(
                "UPDATE instances SET record=?1 WHERE id=?2",
                params![serde_json::to_string(&instance)?, id.to_string()],
            )?;
        }
        tx.commit()?;
        Ok(true)
    }

    /// Persist quiescence for unknown execution without converting it into a manual stop.
    pub(crate) fn quiesce_restart(
        &mut self,
        id: InstanceId,
        plan: &Plan,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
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

    /// Commit one automatic start after the caller confirms termination and disk safety.
    /// The plan, deadline, attempt, and unsuspended control are checked again here.
    /// A remote instance restarts on its own worker once it reported the
    /// previous attempt terminated; the worker must be among `candidates` with
    /// room for it, and not draining or failed.
    pub(crate) fn start_restart(
        &mut self,
        id: InstanceId,
        plan: &Plan,
        now: &BootTime,
        candidates: &[Candidate],
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let instance = super::find_instance(&tx, id)?;
        if decision(instance.spec.restart, &plan.previous) != Decision::Retry {
            return Err(StoreError::Conflict(
                "restart policy does not permit this recorded outcome".into(),
            ));
        }
        if instance.attempt != plan.attempt
            || instance.desired == DesiredState::Absent
            || !matches!(&instance.restart.phase, Phase::Backoff { plan: current, .. } if current.as_ref() == plan)
            || !plan.not_before.reached_by(now)
        {
            return Ok(false);
        }
        if let Some(node) = instance.worker {
            // Never two executions of one replica: the worker must have reported
            // the previous attempt terminated and its resources released.
            if !super::dispatch::terminated(&tx, &instance)? {
                return Ok(false);
            }
            super::drain::admit(&tx, node)?;
            super::failure::admit(&tx, node)?;
            placement::admit_restart(&tx, &instance, candidates)?;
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
        tx.commit()?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
