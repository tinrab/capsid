use capsid_core::testing::Result;
use capsid_model::{
    Instance, InstanceSpec, NodeId, ObservedState, RequestId,
    cluster::Marks,
    restart::{Policy, delay_ms},
    time::{BootId, UnixMillis},
};

use crate::{
    controller::restarts::*,
    testing::{self, new_instance},
};

fn schedule(store: &mut ControllerStore, instance: &Instance) -> capsid_database::Result<Plan> {
    let mut control = instance.restart.clone();
    control.consecutive = control.consecutive.saturating_add(1);
    let delay_ms = delay_ms(control.consecutive);
    let plan = Plan {
        attempt: instance.attempt,
        previous: instance.observed.clone(),
        start_request: RequestId::new(),
        stop_request: RequestId::new(),
        not_before: UnixMillis::from_ms(delay_ms),
    };
    control.phase = Phase::Backoff {
        plan: Box::new(plan.clone()),
        waiting: None,
    };
    assert!(store.observe_restart(
        instance.id,
        instance.attempt,
        &instance.restart,
        control,
        UnixMillis::now()
    )?);
    Ok(plan)
}

fn worker(node: NodeId) -> Candidate {
    testing::small_candidate(node, 4)
}

fn labelled(node: NodeId, labels: &str, taints: &str) -> Result<Candidate> {
    let mut candidate = worker(node);
    candidate.marks = Marks {
        labels: labels.parse()?,
        taints: taints.parse()?,
    };
    Ok(candidate)
}

#[test]
fn test_a_remote_instance_restarts_on_its_own_worker_after_it_reports_termination() -> Result {
    use std::num::NonZeroU64;

    use capsid_model::{
        NodeId,
        execution::Observation,
        worker::{CleanupState, WorkerRecord},
    };

    let mut store = testing::store()?;
    let node = NodeId::new();
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"remote", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/true"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}, "restart":Policy::OnFailure
    }))?;
    let first = store
        .create_instance(new_instance(RequestId::new(), spec).on(node))?
        .instance;
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    store.worker_command(node, Some(&command.receipt()?))?;
    let failed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(1)),
    };
    let mut previous = first.clone();
    previous.observed = failed.clone();
    let plan = schedule(&mut store, &previous)?;
    // The worker has not reported that the failed VM ended.
    assert!(!store.start_restart(first.id, &plan, plan.not_before, &[worker(node)])?);
    let mut observed = command.instance.clone();
    observed.observed = failed.clone();
    store.worker_observation(
        node,
        &Observation {
            checkpoints: Vec::new(),
            lease: None,
            management: Vec::new(),
            collected: Vec::new(),
            sequence: NonZeroU64::MIN,
            command_sequence: command.sequence,
            instance: observed,
            ownership: Some(WorkerRecord {
                instance: first.id,
                attempt: first.attempt,
                host_boot_id: BootId::new(),
                supervisor: None,
                observed: failed,
                cleanup: CleanupState::TerminationConfirmed,
            }),
            held: None,
            completion: None,
        },
        UnixMillis::from_ms(1),
    )?;
    // Only its own worker, and only while that worker is available; a taint
    // the worker gained since does not move it.
    assert!(
        store
            .start_restart(first.id, &plan, plan.not_before, &[])
            .is_err()
    );
    assert!(
        store
            .start_restart(first.id, &plan, plan.not_before, &[worker(NodeId::new())])
            .is_err()
    );
    let tainted = labelled(node, "", "pool=x")?;
    assert!(store.start_restart(first.id, &plan, plan.not_before, &[tainted])?);
    assert!(!store.start_restart(first.id, &plan, plan.not_before, &[worker(node)])?);
    let next = store.find_instance("remote")?;
    assert_ne!(next.attempt, first.attempt);
    assert_eq!(next.worker, node);
    assert_eq!(next.desired, DesiredState::Running);
    Ok(())
}

#[test]
fn test_a_restart_moves_an_instance_off_a_lost_worker() -> Result {
    let mut store = testing::store()?;
    let (lost, other) = (NodeId::new(), NodeId::new());
    let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
        "name":"remote", "image":format!("sha256:{}", "a".repeat(64)), "argv":["/bin/true"], "environment":{},
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}, "restart":Policy::OnFailure,
        "placement":{"labels":{"zone":"b"}}
    }))?;
    let first = store
        .create_instance(new_instance(RequestId::new(), spec).on(lost))?
        .instance;
    store.worker_command(lost, None)?;
    store.forget_worker(lost, RequestId::new(), UnixMillis::from_ms(1))?;
    let failed = store.find_instance("remote")?;
    assert!(matches!(failed.observed, ObservedState::Failed { .. }));
    let plan = schedule(&mut store, &failed)?;
    assert!(
        store
            .start_restart(first.id, &plan, plan.not_before, &[worker(lost)])
            .is_err()
    );
    // The rules it was placed with still choose its next worker.
    let elsewhere = labelled(NodeId::new(), "zone=a", "")?;
    assert!(
        store
            .start_restart(first.id, &plan, plan.not_before, &[elsewhere])
            .is_err()
    );
    let placed = labelled(other, "zone=b", "")?;
    assert!(store.start_restart(first.id, &plan, plan.not_before, &[placed])?);
    let next = store.find_instance("remote")?;
    assert_eq!(next.worker, other);
    assert_ne!(next.attempt, first.attempt);
    assert_eq!(next.previous_attempt, None);
    let command = store.worker_command(other, None)?.ok_or("no command")?;
    assert_eq!(command.attempts.len(), 1);
    Ok(())
}
