use std::fs;

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::{StateRoot, boot_time};
use capsid_model::{
    DesiredState, Instance, NamedCreation, OperationKind, RunSpec, Valid,
    job::{Outcome, RetryRequest},
    run::RunSource,
    time::UnixMillis,
    volume,
    workload::{Spec, State, UpdatePhase, Workload},
};

use crate::{
    NewInstance,
    controller::drain::*,
    testing::{self, small_spec, valid_name},
};

#[test]
fn test_policy_replay_cannot_undo_resume_or_newer_drain_and_survives_projection_loss() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let node = NodeId::new();
    let first = drain::DrainRequest {
        request_id: RequestId::new(),
        timeout_ms: 10_000,
    };
    let initial = store.drain_node(node, first.clone(), UnixMillis::from_ms(100))?;
    assert_eq!(initial.phase, Phase::Drained);
    let resume = RequestId::new();
    store.resume_node(node, resume, UnixMillis::from_ms(200))?;
    assert_eq!(
        store
            .drain_node(node, first.clone(), UnixMillis::from_ms(300))?
            .phase,
        Phase::Enabled
    );
    let second = drain::DrainRequest {
        request_id: RequestId::new(),
        timeout_ms: 20_000,
    };
    store.drain_node(node, second.clone(), UnixMillis::from_ms(400))?;
    assert_eq!(
        store
            .resume_node(node, resume, UnixMillis::from_ms(500))?
            .policy
            .as_ref()
            .map(|p| p.request_id),
        Some(second.request_id)
    );
    let mut changed = first.clone();
    changed.timeout_ms = 11_000;
    assert!(matches!(
        store.drain_node(node, changed, UnixMillis::from_ms(600)),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert!(matches!(
        store.resume_node(node, first.request_id, UnixMillis::from_ms(600)),
        Err(ref error) if error.category() == Category::Conflict
    ));
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .node_drain(node, UnixMillis::from_ms(700))?
            .policy
            .as_ref()
            .map(|p| p.request_id),
        Some(second.request_id)
    );
    assert_eq!(
        store
            .resume_node(node, resume, UnixMillis::from_ms(800))?
            .policy
            .as_ref()
            .map(|p| p.request_id),
        Some(second.request_id)
    );
    Ok(())
}

#[test]
fn test_draining_refuses_new_explicit_work_storage_and_starts_but_preserves_receipts() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let request = RequestId::new();
    let spec = small_spec("accepted");
    let first = store.create_instance(NewInstance::new(request, spec.clone()).on(node))?;
    let volume_request = RequestId::new();
    let volume_spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume_on(
        volume_request,
        Valid::create(volume_spec.clone())?,
        Some(node),
    )?;
    store.observe_volume(volume.id, volume::State::Ready)?;
    store.drain_node(
        node,
        drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 10_000,
        },
        UnixMillis::from_ms(100),
    )?;
    assert_eq!(
        store
            .create_instance(NewInstance::new(request, spec).on(node))?
            .instance
            .id,
        first.instance.id
    );
    assert_eq!(
        store
            .create_volume_on(
                volume_request,
                Valid::create(volume_spec.clone())?,
                Some(node)
            )?
            .id,
        volume.id
    );
    assert!(matches!(
        store.create_instance(NewInstance::new(RequestId::new(), small_spec("new")).on(node)),
        Err(ref error) if error.is_busy()
    ));
    assert!(matches!(
        store.create_volume_on(
            RequestId::new(),
            Valid::create(volume::Spec {
                name: valid_name("new"),
                ..volume_spec
            })?,
            Some(node)
        ),
        Err(ref error) if error.is_busy()
    ));
    let run: RunSpec = serde_json::from_value(
        serde_json::json!({"name":"pending","image":"hello","resources":small_spec("pending").resources}),
    )?;
    assert!(matches!(
        store.begin_run_on(
            RequestId::new(),
            run,
            RunSource::Registry {
                reference: "hello".parse()?,
                pull_request: RequestId::new()
            },
            Some(node)
        ),
        Err(ref error) if error.is_busy()
    ));
    assert!(matches!(
        store.request_operation(first.instance.id, RequestId::new(), OperationKind::Start),
        Err(ref error) if error.is_busy()
    ));
    let status = store.node_drain(node, UnixMillis::from_ms(200))?;
    assert_eq!(status.phase, Phase::Blocked);
    // Nothing references the ready volume, so the drain moves it.
    assert!(
        status
            .blockers
            .iter()
            .any(|b| matches!(b, Blocker::MovingVolume { .. }))
    );
    assert_eq!(store.drain_volume_moves()?.len(), 1);
    assert!(
        status
            .blockers
            .iter()
            .any(|b| matches!(b, Blocker::DirectInstance { .. }))
    );
    assert_eq!(
        store.node_drain(node, UnixMillis::from_ms(20_000))?.phase,
        Phase::DeadlineExceeded
    );
    assert_eq!(store.find_instance("accepted")?.id, first.instance.id);
    Ok(())
}

fn bound_workload(
    store: &mut ControllerStore,
    node: NodeId,
    kind: &str,
) -> Result<(Workload, Instance)> {
    let spec: Spec = serde_json::from_value(
        serde_json::json!({"name":"service","kind":kind,"image":"hello","egress":"none","placement":{"mode":"cluster"}}),
    )?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?;
    let revision = store.find_workload_revision(workload.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = valid_name("serving");
    let mut resolved = small_spec("serving");
    resolved.resources = run.launch.resources.clone();
    let instance = store
        .create_instance(
            NewInstance::new(workload.replicas[0].run_request, resolved)
                .run(NamedCreation {
                    run,
                    manifest: format!("sha256:{}", "b".repeat(64)).parse()?,
                })
                .on(node),
        )?
        .instance;
    store.observe_replica(
        workload.id,
        workload.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok((store.find_workload("service")?, instance))
}

#[test]
fn test_job_deadline_is_observational_and_finished_data_requires_operator_cleanup() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let (workload, instance) = bound_workload(&mut store, node, "job")?;
    let now = UnixMillis::now();
    store.drain_node(
        node,
        drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 1000,
        },
        now,
    )?;
    assert_eq!(store.node_drain(node, now)?.phase, Phase::Draining);
    assert_eq!(
        store.node_drain(node, now.after(2000))?.phase,
        Phase::DeadlineExceeded
    );
    assert_eq!(
        store.find_instance(instance.id)?.desired,
        DesiredState::Running
    );
    let job = workload.job.ok_or("missing finite run")?;
    let run = store.find_job_run(workload.id.to_string(), job)?;
    let mut finished = run.clone();
    finished.attempts = 1;
    finished.state = capsid_model::job::State::Finished {
        result: Outcome::Exited {
            attempt: instance.attempt,
            outcome: capsid_protocol::ExitOutcome::Code(0),
        },
    };
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    assert!(store.observe_job(&run, &finished)?);
    assert_eq!(store.node_drain(node, now)?.phase, Phase::Blocked);
    assert!(
        store
            .node_drain(node, now)?
            .blockers
            .iter()
            .any(|b| matches!(b, Blocker::Job { active: false, .. }))
    );
    assert!(matches!(
        store.retry_job(
            workload.id.to_string(),
            &RetryRequest {
                request_id: RequestId::new(),
                allow_unknown: false,
            },
            UnixMillis::now(),
            &boot_time()?
        ),
        Err(ref error) if error.is_busy()
    ));
    assert_eq!(store.list_job_runs(workload.id.to_string())?.len(), 1);
    Ok(())
}

#[test]
fn test_drain_uses_one_stable_rollout_and_failed_replacement_requires_new_operator_intent() -> Result
{
    let mut store = testing::store()?;
    let node = NodeId::new();
    let (workload, instance) = bound_workload(&mut store, node, "service")?;
    let now = UnixMillis::now();
    let request = drain::DrainRequest {
        request_id: RequestId::new(),
        timeout_ms: 60_000,
    };
    store.drain_node(node, request.clone(), now)?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let current = store.find_workload("service")?;
    let rollout = current.replicas[0].rollout.clone().ok_or("no migration")?;
    assert_eq!(rollout.previous_instance, instance.id);
    assert_eq!(rollout.selection.revision, workload.revision);
    assert_eq!(
        rollout.migration.as_ref().map(|m| m.request_id),
        Some(request.request_id)
    );
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(
        store.find_workload("service")?.replicas[0]
            .rollout
            .as_ref()
            .map(|r| r.selection.run_request),
        Some(rollout.selection.run_request)
    );
    store.advance_rollout(
        workload.id,
        current.replicas[0].id,
        &rollout,
        UpdatePhase::Failed {
            reason: "candidate failed".into(),
        },
        None,
        UnixMillis::now(),
    )?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_eq!(store.node_drain(node, now)?.phase, Phase::Blocked);
    assert_eq!(
        store.find_workload("service")?.replicas[0]
            .rollout
            .as_ref()
            .map(|r| r.selection.run_request),
        Some(rollout.selection.run_request)
    );
    store.drain_node(
        node,
        drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        },
        now,
    )?;
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    assert_ne!(
        store.find_workload("service")?.replicas[0]
            .rollout
            .as_ref()
            .map(|r| r.selection.run_request),
        Some(rollout.selection.run_request)
    );
    assert_eq!(
        store.find_instance("serving")?.desired,
        DesiredState::Running
    );
    Ok(())
}
