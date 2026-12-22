use std::collections::BTreeSet;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    Instance, InstanceSpec, ObservedState, RequestId, Runtime, RuntimeMode,
    restart::{Policy, delay_ms},
    time::{BootId, UnixMillis},
};

use crate::{
    controller::restarts::*,
    testing::{self, image_id, new_instance, spec},
};

fn instance(store: &mut ControllerStore, policy: Policy) -> Result<Instance> {
    let spec = InstanceSpec {
        image: image_id('a'),
        argv: vec!["/bin/true".to_owned()],
        restart: policy,
        ..spec("retry")
    };
    Ok(store
        .create_instance(new_instance(RequestId::new(), spec))?
        .instance)
}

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

#[test]
fn test_backoff_deadline_and_retry_identity_survive_reopen_and_commit_one_attempt() -> Result {
    let directory = tempfile::tempdir()?;
    let path = StateRoot::new(directory.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first = instance(&mut store, Policy::OnFailure)?;
    store.end_attempt(
        &first,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
        },
        UnixMillis::now(),
    )?;
    let current = store.find_instance("retry")?;
    let plan = schedule(&mut store, &current)?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert!(!store.start_restart(
        first.id,
        &plan,
        UnixMillis::from_ms(plan.not_before.as_ms() - 1),
        &[worker(first.worker)]
    )?);
    assert!(store.start_restart(first.id, &plan, plan.not_before, &[worker(first.worker)])?);
    assert!(!store.start_restart(first.id, &plan, plan.not_before, &[worker(first.worker)])?);
    let next = store.find_instance("retry")?;
    assert_ne!(next.attempt, first.attempt);
    assert_eq!(next.restart.restarts, 1);
    assert_eq!(next.restart.consecutive, 1);
    assert_eq!(store.list_attempts("retry")?.len(), 2);
    Ok(())
}

#[test]
fn test_stop_cancels_backoff_atomically_and_an_old_stop_retry_cannot_suspend_a_later_manual_start()
-> Result {
    let directory = tempfile::tempdir()?;
    let path = StateRoot::new(directory.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first = instance(&mut store, Policy::UnlessStopped)?;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
        UnixMillis::now(),
    )?;
    let current = store.find_instance("retry")?;
    let plan = schedule(&mut store, &current)?;
    let stop = RequestId::new();
    store.request_operation(first.id, stop, OperationKind::Stop, UnixMillis::now())?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.find_instance("retry")?.restart.phase,
        Phase::Suspended
    );
    assert!(!store.start_restart(first.id, &plan, plan.not_before, &[worker(first.worker)])?);
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    store.request_operation(first.id, stop, OperationKind::Stop, UnixMillis::now())?;
    let current = store.find_instance("retry")?;
    assert!(matches!(current.restart.phase, Phase::Watching { .. }));
    assert_eq!(current.restart.consecutive, 0);
    Ok(())
}

#[test]
fn test_quiescing_unknown_execution_preserves_its_original_uncertain_history() -> Result {
    let mut store = testing::store()?;
    let first = instance(&mut store, Policy::UnlessStopped)?;
    let unknown = ObservedState::Unknown {
        reason: "lost supervisor".into(),
    };
    store.observe_instance(first.id, first.attempt, unknown.clone(), UnixMillis::now())?;
    let current = store.find_instance("retry")?;
    let plan = schedule(&mut store, &current)?;
    store.quiesce_restart(first.id, &plan, UnixMillis::now())?;
    assert_eq!(store.find_instance("retry")?.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .find_operation(store.find_instance("retry")?.operation)?
            .state,
        capsid_model::OperationState::Pending
    );
    assert!(matches!(
        store.request_operation(first.id, plan.stop_request, OperationKind::Stop, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.get_operation_for_request(plan.stop_request, first.id, OperationKind::Stop),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.find_instance("retry")?.restart.phase,
        Phase::Backoff { .. }
    ));
    store.end_attempt(
        &first,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    assert!(store.start_restart(first.id, &plan, plan.not_before, &[worker(first.worker)])?);
    assert_eq!(store.list_attempts("retry")?[0].observed, unknown);
    Ok(())
}

fn worker(node: capsid_model::NodeId) -> Candidate {
    use capsid_placement::node::{Capability, Capacity, Report, Scheduling};
    Candidate {
        node,
        report: Report {
            restore: None,
            peer_network: None,
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            ingress: None,
            capabilities: [Capability::Execution].into(),
            id: node,
            execution_error: None,
            boot_id: BootId::new(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            settled_at: Default::default(),
            scheduling: Some(Scheduling {
                labels: Default::default(),
                taints: Default::default(),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
                gpu_headroom_percent: 0,
            }),
            capacity: Capacity {
                logical_cpus: 4,
                vcpus: 4,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_total_bytes: 8 << 30,
                storage_available_bytes: 8 << 30,
                checkpoint_total_bytes: 1 << 40,
                checkpoint_free_bytes: 1 << 40,
                gpus: Vec::new(),
            },
        },
    }
}

fn labelled(node: capsid_model::NodeId, labels: &str, taints: &str) -> Result<Candidate> {
    let mut candidate = worker(node);
    let scheduling = candidate
        .report
        .scheduling
        .as_mut()
        .ok_or("no scheduling")?;
    scheduling.labels = labels.parse()?;
    scheduling.taints = taints.parse()?;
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
    use capsid_model::NodeId;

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
