use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Name, NamedCreation, ObservedState, OperationKind, Valid, restart,
    time::UnixMillis,
    workload::{self, Spec, UpdatePhase},
};

use crate::{
    ControllerStore,
    controller::workloads::{self, scaling::*},
    testing,
    testing::new_instance,
};

fn spec(count: u16) -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name":"web","kind":"service","image":"mutable","egress":"none","replicas":count
    }))?)
}

fn bind(store: &mut ControllerStore, workload: &Workload, index: usize) -> Result<Instance> {
    let replica = &workload.replicas[index];
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let mut resolved: capsid_model::InstanceSpec = testing::small_spec(run.name.as_str());
    resolved.restart = revision.spec.launch.restart;
    let created = store
        .create_instance(
            new_instance(replica.run_request, resolved).run(NamedCreation {
                run,
                manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
            }),
        )?
        .instance;
    store.observe_instance(
        created.id,
        created.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    store.observe_replica(
        workload.id,
        replica.id,
        &replica.state,
        State::Bound {
            instance: created.id,
        },
        UnixMillis::now(),
    )?;
    Ok(store.find_instance(created.id)?)
}

#[test]
fn test_count_only_changes_keep_template_and_receipts_never_reapply_historical_intent() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let deploy = RequestId::new();
    let first = store.deploy_workload(deploy, Valid::create(spec(1)?)?, UnixMillis::now())?;
    let request = RequestId::new();
    let three = store.scale_workload("web", request, 3, UnixMillis::now())?;
    assert_eq!(three.replicas[0], first.replicas[0]);
    assert_eq!(three.revision, first.revision);
    assert_eq!(three.template_generation, first.template_generation);
    assert_eq!(three.generation, first.generation + 1);
    assert!(
        three
            .replicas
            .iter()
            .all(|replica| replica.rollout.is_none())
    );
    assert_eq!(store.list_workload_revisions("web")?.len(), 1);
    let zero = store.scale_workload("web", RequestId::new(), 0, UnixMillis::now())?;
    assert!(zero.replicas.iter().all(|replica| matches!(
        replica.state,
        State::Retiring {
            phase: RetirementPhase::Withdrawing,
            ..
        }
    )));
    for replica in &zero.replicas {
        assert!(!workloads::launch_allowed(
            &store.connection,
            replica.run_request
        )?);
    }
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.scale_workload("web", request, 3, UnixMillis::now())?,
        zero
    );
    assert_eq!(
        store.deploy_workload(deploy, Valid::create(spec(1)?)?, UnixMillis::now())?,
        zero
    );
    assert_eq!(
        store.get_workload_selection(request)?,
        Some(desired(&three))
    );
    let two = store.scale_workload("web", RequestId::new(), 2, UnixMillis::now())?;
    let fresh = two
        .replicas
        .iter()
        .filter(|replica| replica.state == State::Pending)
        .collect::<Vec<_>>();
    assert_eq!(fresh.len(), 2);
    assert!(fresh.iter().all(|replica| {
        zero.replicas
            .iter()
            .all(|old| old.id != replica.id && old.run_request != replica.run_request)
    }));
    Ok(())
}

#[test]
fn test_scaling_down_stops_the_replicas_that_carry_the_least() -> Result {
    let mut store = testing::store()?;
    let first = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec(3)?)?,
        UnixMillis::now(),
    )?;
    let mut busy = BTreeMap::new();
    for (index, requests) in [2, 0, 5].into_iter().enumerate() {
        busy.insert(bind(&mut store, &first, index)?.attempt, requests);
    }

    let tx = store.connection.write()?;
    let mut workload = workloads::find(&tx, first.id)?;
    workloads::scale_in_transaction(&tx, &mut workload, 1, &busy, UnixMillis::now())?;
    let kept: Vec<_> = workload
        .replicas
        .iter()
        .filter(|replica| active(replica))
        .map(|replica| replica.ordinal)
        .collect();
    assert_eq!(kept, [2]);
    Ok(())
}

#[test]
fn test_retirement_suspends_restart_and_cancels_an_already_accepted_start_atomically() -> Result {
    let mut store = testing::store()?;
    let mut definition = spec(1)?;
    definition.template.launch.restart = restart::Policy::UnlessStopped;
    let first = store.deploy_workload(
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let instance = bind(&mut store, &first, 0)?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    // Pending startup can own no established application stream, but its old
    // create/start operation must not launch after scale acceptance.
    let zero = store.scale_workload("web", RequestId::new(), 0, UnixMillis::now())?;
    let current = store.find_instance(instance.id)?;
    assert_eq!(current.desired, DesiredState::Stopped);
    assert_eq!(current.restart.phase, Phase::Suspended);
    assert!(matches!(
        store.request_operation(instance.id, RequestId::new(), OperationKind::Start, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(zero.replicas[0].retirement_launches().len(), 1);
    Ok(())
}

#[test]
fn test_scale_down_prefers_unhealthy_replicas_and_preserves_manual_suspension() -> Result {
    let mut store = testing::store()?;
    let first = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec(3)?)?,
        UnixMillis::now(),
    )?;
    let good = bind(&mut store, &first, 2)?;
    let one = store.scale_workload("web", RequestId::new(), 1, UnixMillis::now())?;
    assert!(matches!(one.replicas[2].state, State::Bound { instance } if instance == good.id));
    store.request_operation(
        good.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let current = store.find_workload("web")?;
    assert_eq!(current.replicas.len(), 3);
    assert_eq!(
        current.replicas[2].run_request,
        first.replicas[2].run_request
    );
    assert!(store.manually_stopped(&store.find_instance(good.id)?)?);
    Ok(())
}

#[test]
fn test_a_failed_candidate_halts_the_update_and_count_changes_do_not_retry_it() -> Result {
    let mut store = testing::store()?;
    let first = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec(3)?)?,
        UnixMillis::now(),
    )?;
    for index in 0..3 {
        bind(&mut store, &first, index)?;
    }
    let mut changed = spec(3)?;
    changed.template.launch.argv = vec!["replacement".into()];
    let updated =
        store.deploy_workload(RequestId::new(), Valid::create(changed)?, UnixMillis::now())?;
    assert_eq!(
        updated
            .replicas
            .iter()
            .filter(|replica| replica.rollout.is_some())
            .count(),
        1
    );
    let failed = updated.replicas[0].rollout.as_ref().ok_or("no rollout")?;
    store.advance_rollout(
        first.id,
        first.replicas[0].id,
        failed,
        UpdatePhase::Failed {
            reason: "readiness".into(),
        },
        None,
        UnixMillis::now(),
    )?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let next = store.find_workload("web")?;
    assert!(next.replicas[1].rollout.is_none());
    assert!(next.replicas[2].rollout.is_none());
    let scaled = store.scale_workload("web", RequestId::new(), 4, UnixMillis::now())?;
    assert_eq!(scaled.template_generation, updated.template_generation);
    assert_eq!(
        scaled.replicas[0].rollout.as_ref(),
        Some(&workload::Rollout {
            phase: UpdatePhase::Failed {
                reason: "readiness".into()
            },
            ..failed.clone()
        })
    );
    assert_eq!(scaled.replicas[3].generation, updated.template_generation);
    Ok(())
}

#[test]
fn test_jobs_and_exclusive_mounts_reject_scaling_before_receipt_or_launch_allocation() -> Result {
    let mut store = testing::store()?;
    let mut job = spec(1)?;
    job.template.kind = Kind::Job;
    let first = store.deploy_workload(RequestId::new(), Valid::create(job)?, UnixMillis::now())?;
    let request = RequestId::new();
    assert!(matches!(
        store.scale_workload("web", request, 2, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));
    assert_eq!(store.find_workload("web")?, first);
    assert!(store.get_workload_selection(request)?.is_none());
    for read_only in [false, true] {
        let mounted: Spec = serde_json::from_value(serde_json::json!({
            "name":"mounted","kind":"service","image":"mutable","replicas":2,
            "mounts":[{"volume":"data","target":"/data","read_only":read_only}]
        }))?;
        assert!(Valid::create(mounted).is_err());
    }
    assert!(store.get_workload_selection(request)?.is_none());
    assert_eq!(store.list_workloads()?.len(), 1);
    Ok(())
}
