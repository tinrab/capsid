//! Retry decisions and manual lifecycle intent share one controller transaction.

use rusqlite::{TransactionBehavior, params};

use super::{ControllerStore, StoreError, request_in_transaction};
use crate::{
    domain::{AttemptId, DesiredState, InstanceId, OperationKind},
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
        candidates: &[crate::placement::Candidate],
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
            crate::placement::admit_restart(&tx, &instance, candidates)?;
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
mod tests {
    use super::*;
    use crate::{
        domain::{Instance, InstanceSpec, ObservedState, RequestId},
        restart::{Policy, delay_ms},
    };

    fn instance(
        store: &mut ControllerStore,
        policy: Policy,
    ) -> Result<Instance, Box<dyn std::error::Error>> {
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"retry", "image":"a".repeat(64), "argv":["/bin/true"], "env":{},
            "resources":crate::domain::ResourceLimits::default(), "restart":policy
        }))?;
        Ok(store.create(RequestId::new(), spec)?.instance)
    }

    fn schedule(store: &mut ControllerStore, instance: &Instance) -> Result<Plan, StoreError> {
        let mut control = instance.restart.clone();
        control.consecutive = control.consecutive.saturating_add(1);
        let delay_ms = delay_ms(control.consecutive);
        let plan = Plan {
            attempt: instance.attempt,
            previous: instance.observed.clone(),
            start_request: RequestId::new(),
            stop_request: RequestId::new(),
            delay_ms,
            not_before: BootTime {
                boot_id: "test".into(),
                millis: delay_ms,
            },
        };
        control.phase = Phase::Backoff {
            plan: Box::new(plan.clone()),
            waiting: None,
        };
        assert!(store.observe_restart(
            instance.id,
            instance.attempt,
            &instance.restart,
            control
        )?);
        Ok(plan)
    }

    #[test]
    fn backoff_deadline_and_retry_identity_survive_reopen_and_commit_one_attempt()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let first = instance(&mut store, Policy::OnFailure)?;
        store.observe(
            first.id,
            first.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(7)),
            },
        )?;
        let current = store.get("retry")?;
        let plan = schedule(&mut store, &current)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert!(!store.start_restart(
            first.id,
            &plan,
            &BootTime {
                boot_id: "test".into(),
                millis: 999
            },
            &[]
        )?);
        assert!(store.start_restart(first.id, &plan, &plan.not_before, &[])?);
        assert!(!store.start_restart(first.id, &plan, &plan.not_before, &[])?);
        let next = store.get("retry")?;
        assert_ne!(next.attempt, first.attempt);
        assert_eq!(next.restart.restarts, 1);
        assert_eq!(next.restart.consecutive, 1);
        assert_eq!(store.attempts("retry")?.len(), 2);
        Ok(())
    }

    #[test]
    fn stop_cancels_backoff_atomically_and_an_old_stop_retry_cannot_suspend_a_later_manual_start()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let first = instance(&mut store, Policy::UnlessStopped)?;
        store.observe(
            first.id,
            first.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(0)),
            },
        )?;
        let current = store.get("retry")?;
        let plan = schedule(&mut store, &current)?;
        let stop = RequestId::new();
        store.request(first.id, stop, OperationKind::Stop)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.get("retry")?.restart.phase, Phase::Suspended);
        assert!(!store.start_restart(first.id, &plan, &plan.not_before, &[])?);
        store.request(first.id, RequestId::new(), OperationKind::Start)?;
        store.request(first.id, stop, OperationKind::Stop)?;
        let current = store.get("retry")?;
        assert!(matches!(current.restart.phase, Phase::Watching { .. }));
        assert_eq!(current.restart.consecutive, 0);
        Ok(())
    }

    #[test]
    fn quiescing_unknown_execution_preserves_its_original_uncertain_history()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
        let first = instance(&mut store, Policy::UnlessStopped)?;
        let unknown = ObservedState::Unknown {
            reason: "lost supervisor".into(),
        };
        store.observe(first.id, first.attempt, unknown.clone())?;
        let current = store.get("retry")?;
        let plan = schedule(&mut store, &current)?;
        store.quiesce_restart(first.id, &plan)?;
        assert_eq!(store.get("retry")?.desired, DesiredState::Stopped);
        assert_eq!(
            store.operation(store.get("retry")?.operation)?.state,
            crate::domain::OperationState::Pending
        );
        assert!(matches!(
            store.request(first.id, plan.stop_request, OperationKind::Stop),
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            store.operation_for_request(plan.stop_request, first.id, OperationKind::Stop),
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            store.get("retry")?.restart.phase,
            Phase::Backoff { .. }
        ));
        store.observe(
            first.id,
            first.attempt,
            ObservedState::Stopped { outcome: None },
        )?;
        assert!(store.start_restart(first.id, &plan, &plan.not_before, &[])?);
        assert_eq!(store.attempts("retry")?[0].observed, unknown);
        Ok(())
    }

    fn worker(node: crate::domain::NodeId) -> crate::placement::Candidate {
        use crate::node::{Capability, Capacity, Inspection, Scheduling};
        crate::placement::Candidate {
            node,
            report: Inspection {
                peer_network: None,
                ingress: None,
                capabilities: [Capability::Execution].into(),
                id: node,
                execution_error: None,
                boot_id: "test".into(),
                architecture: "x86_64".into(),
                operating_system: "linux".into(),
                runtime: "firecracker".into(),
                diagnostic_unjailed: true,
                scheduling: Some(Scheduling {
                    history_version: Some(crate::versions::CLUSTER),
                    jobs_version: Some(crate::versions::CLUSTER),
                    version: 1,
                    labels: Default::default(),
                    public_egress: false,
                    overhead_mib: 128,
                    public_egress_mib: 256,
                }),
                capacity: Capacity {
                    logical_cpus: 4,
                    memory_total_mib: 4096,
                    memory_available_mib: 4096,
                    storage_total_bytes: 8 << 30,
                    storage_available_bytes: 8 << 30,
                },
            },
        }
    }

    #[test]
    fn a_remote_instance_restarts_on_its_own_worker_after_it_reports_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::{
            domain::{CleanupState, NodeId, WorkerRecord},
            execution::{Observation, command_receipt},
        };
        use std::num::NonZeroU64;

        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let node = NodeId::new();
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"remote", "image":"a".repeat(64), "argv":["/bin/true"], "env":{},
            "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}, "restart":Policy::OnFailure
        }))?;
        let first = store
            .create_on(RequestId::new(), spec, Some(node))?
            .instance;
        let command = store
            .worker_command(node, None, false)?
            .ok_or("no command")?;
        store.worker_command(node, Some(&command_receipt(&command)?), false)?;
        let failed = ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(1)),
        };
        let mut previous = first.clone();
        previous.observed = failed.clone();
        let plan = schedule(&mut store, &previous)?;
        // The worker has not reported that the failed VM ended.
        assert!(!store.start_restart(first.id, &plan, &plan.not_before, &[worker(node)])?);
        let mut observed = command.instance.clone();
        observed.observed = failed.clone();
        store.worker_observation(
            node,
            &Observation {
                management: Vec::new(),
                collected: Vec::new(),
                sequence: NonZeroU64::MIN,
                command_sequence: command.sequence,
                instance: observed,
                ownership: Some(WorkerRecord {
                    instance: first.id,
                    attempt: first.attempt,
                    host_boot_id: "boot".into(),
                    supervisor: None,
                    observed: failed,
                    cleanup: CleanupState::TerminationConfirmed,
                }),
                completion: None,
            },
        )?;
        // Only its own worker, and only while that worker is available.
        assert!(
            store
                .start_restart(first.id, &plan, &plan.not_before, &[])
                .is_err()
        );
        assert!(
            store
                .start_restart(first.id, &plan, &plan.not_before, &[worker(NodeId::new())])
                .is_err()
        );
        assert!(store.start_restart(first.id, &plan, &plan.not_before, &[worker(node)])?);
        assert!(!store.start_restart(first.id, &plan, &plan.not_before, &[worker(node)])?);
        let next = store.get("remote")?;
        assert_ne!(next.attempt, first.attempt);
        assert_eq!(next.worker, Some(node));
        assert_eq!(next.desired, DesiredState::Running);
        Ok(())
    }
}
