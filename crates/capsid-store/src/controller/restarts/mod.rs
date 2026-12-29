use capsid_database::{Result, StoreError};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, OperationKind, RequestId,
    restart::{Control, Decision, Origin, Phase, Plan, decision},
    time::UnixMillis,
};
use capsid_placement::{Candidate, Choice};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore,
    dispatch::{self, departures},
    instances::{self, request_in_transaction, update_instance},
    placement,
    projects::policy,
};

impl ControllerStore {
    pub fn observe_restart(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
        expected: &Control,
        control: Control,
        now: UnixMillis,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, id)?;
        if instance.attempt != attempt
            || instance.desired == DesiredState::Absent
            || &instance.restart != expected
        {
            return Ok(false);
        }

        if instance.restart != control {
            instance.restart = control;
            update_instance(&tx, &instance, now)?;
        }

        tx.commit()?;
        Ok(true)
    }

    pub fn quiesce_restart(&mut self, id: InstanceId, plan: &Plan, now: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let instance = instances::find(&tx, id)?;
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
                now,
            )?;
        }

        tx.commit()
    }

    pub fn start_restart(
        &mut self,
        id: InstanceId,
        plan: &Plan,
        now: UnixMillis,
        candidates: &[Candidate],
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let instance = instances::find(&tx, id)?;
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

        // Never two executions of one replica: the worker must have reported
        // the previous attempt terminated and its resources released.
        if !dispatch::terminated(&tx, &instance)? {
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
            now,
        )?;
        tx.commit()?;
        Ok(true)
    }
}

// Starts a stopped instance again: on its own worker, or on another when that
// worker was lost.
pub(crate) fn start_again(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
    request: RequestId,
    origin: Origin<'_>,
    now: UnixMillis,
) -> Result<()> {
    let Choice { node: target, gpu } =
        placement::admit_restart(connection, instance, candidates, now)?;
    placement::admit_node(connection, target)?;
    if target != instance.worker {
        departures::hand_over(connection, instance.id, target, now)?;
    }

    request_in_transaction(
        connection,
        None,
        instance.id,
        request,
        OperationKind::Start,
        origin,
        now,
    )?;
    // It may get another kind of GPU than the last time, or another speed.
    let network_mib = policy::network_mib(connection, instance.project)?;
    if gpu != instance.gpu_kind || network_mib != instance.network_mib {
        let mut started = instances::find(connection, instance.id)?;
        started.gpu_kind = gpu;
        started.network_mib = network_mib;
        update_instance(connection, &started, now)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
