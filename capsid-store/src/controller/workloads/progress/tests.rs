use capsid_core::testing::Result;
use capsid_model::{
    Instance, Name, NamedCreation, ObservedState, RequestId, RevisionId, Valid,
    time::UnixMillis,
    workload::{
        AcquisitionState, Replica, Spec, State, UpdatePhase, UpdateState, UpdateStatus, Workload,
    },
};
use capsid_protocol::ContentDigest;
use serde_json::json;

use crate::{ControllerStore, testing, testing::new_instance};

fn spec(argv: &str, update: serde_json::Value) -> Result<Spec> {
    Ok(serde_json::from_value(json!({
        "name": "web", "kind": "service", "image": "mutable", "egress": "none",
        "replicas": 3, "argv": [argv], "update": update,
    }))?)
}

// A ready instance for `request`, as a worker would report it.
fn ready(
    store: &mut ControllerStore,
    revision: RevisionId,
    request: RequestId,
) -> Result<Instance> {
    let revision = store.find_workload_revision(revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let created = store
        .create_instance(
            new_instance(request, testing::small_spec(run.name.as_str())).run(NamedCreation {
                run,
                manifest: ContentDigest::read(b"manifest".as_slice())?,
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
    Ok(store.find_instance(created.id)?)
}

// Binds a replica to a ready instance.
fn bind(store: &mut ControllerStore, workload: &Workload, replica: &Replica) -> Result {
    let instance = ready(store, replica.revision, replica.run_request)?;
    store.observe_replica(
        workload.id,
        replica.id,
        &replica.state,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    Ok(())
}

// Deploys `first`, binds every replica to a ready instance, and lets the
// first update succeed.
fn running(store: &mut ControllerStore, first: Spec) -> Result<Workload> {
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(first)?, UnixMillis::now())?;
    // A revert needs the revision's image pinned.
    let source = store.request_revision_source(workload.revision)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: ContentDigest::read(b"manifest".as_slice())?,
            resolved: Box::new(testing::small_spec("web")),
        },
    )?;
    for replica in &workload.replicas {
        bind(store, &workload, replica)?;
    }
    store.reconcile_workload(workload.id, UnixMillis::now())?;
    let workload = store.find_workload("web")?;
    assert_eq!(state(&workload), UpdateState::Succeeded);
    assert_eq!(workload.healthy, Some(workload.revision));
    Ok(workload)
}

fn state(workload: &Workload) -> UpdateState {
    workload
        .update_status
        .as_ref()
        .map_or(UpdateState::Progressing, |status| status.state.clone())
}

fn rolling(workload: &Workload) -> Vec<usize> {
    workload
        .replicas
        .iter()
        .enumerate()
        .filter(|(_, replica)| {
            replica
                .rollout
                .as_ref()
                .is_some_and(|rollout| !rollout.phase.terminal())
        })
        .map(|(index, _)| index)
        .collect()
}

// Finishes replica `index`'s rollout on a ready candidate.
fn succeed(store: &mut ControllerStore, workload: &Workload, index: usize) -> Result {
    let replica = &workload.replicas[index];
    let rollout = replica.rollout.as_ref().ok_or("no rollout")?;
    let candidate = ready(
        store,
        rollout.selection.revision,
        rollout.selection.run_request,
    )?;
    store.advance_rollout(
        workload.id,
        replica.id,
        rollout,
        UpdatePhase::Succeeded,
        Some(candidate.id),
        UnixMillis::now(),
    )?;
    Ok(())
}

fn fail(store: &mut ControllerStore, workload: &Workload, index: usize) -> Result {
    let replica = &workload.replicas[index];
    let rollout = replica.rollout.as_ref().ok_or("no rollout")?;
    store.advance_rollout(
        workload.id,
        replica.id,
        rollout,
        UpdatePhase::Failed {
            reason: "readiness".into(),
        },
        None,
        UnixMillis::now(),
    )?;
    Ok(())
}

#[test]
fn test_a_failed_replica_halts_the_update_and_max_parallel_bounds_the_batch() -> Result {
    let mut store = testing::store()?;
    let first = running(&mut store, spec("one", json!({"max_parallel": 2}))?)?;
    let updated = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec("two", json!({"max_parallel": 2}))?)?,
        UnixMillis::now(),
    )?;
    assert_eq!(rolling(&updated), [0, 1]);
    assert_eq!(state(&updated), UpdateState::Progressing);

    fail(&mut store, &updated, 0)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let halted = store.find_workload("web")?;
    assert!(
        matches!(state(&halted), UpdateState::Failed { reason } if reason.contains("replica 0 failed"))
    );
    // The other replica's rollout aborts, and the third never starts.
    assert!(matches!(
        halted.replicas[1]
            .rollout
            .as_ref()
            .map(|rollout| &rollout.phase),
        Some(UpdatePhase::Aborting { .. })
    ));
    assert!(halted.replicas[2].rollout.is_none());
    assert_eq!(halted.healthy, Some(first.revision));
    Ok(())
}

#[test]
fn test_canaries_pause_the_update_until_it_is_promoted() -> Result {
    let mut store = testing::store()?;
    let first = running(&mut store, spec("one", json!({"canary": 1}))?)?;
    let updated = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec("two", json!({"canary": 1, "max_parallel": 2}))?)?,
        UnixMillis::now(),
    )?;
    assert_eq!(rolling(&updated), [0]);
    assert!(
        store
            .promote_workload("web", RequestId::new(), UnixMillis::now())
            .is_err()
    );

    succeed(&mut store, &updated, 0)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let paused = store.find_workload("web")?;
    assert_eq!(state(&paused), UpdateState::Paused);
    assert_eq!(rolling(&paused), [] as [usize; 0]);
    assert_eq!(
        paused.update_status.as_ref().map(|status| status.updated),
        Some(1)
    );

    let request = RequestId::new();
    let promoted = store.promote_workload("web", request, UnixMillis::now())?;
    assert_eq!(state(&promoted), UpdateState::Progressing);
    assert_eq!(rolling(&promoted), [1, 2]);
    // Promoting again changes nothing, whether it is a retry or not.
    for request in [request, RequestId::new()] {
        assert_eq!(
            store.promote_workload("web", request, UnixMillis::now())?,
            promoted
        );
    }
    Ok(())
}

#[test]
fn test_a_retried_action_stays_in_the_replica_of_its_first_try() -> Result {
    let mut store = testing::store()?;
    let mut first = spec("one", json!({}))?;
    first.actions = serde_json::from_value(json!({"flush": {"argv": ["/flush"]}}))?;
    let workload =
        store.deploy_workload(RequestId::new(), Valid::create(first)?, UnixMillis::now())?;
    let flush = Name::create("flush")?;
    let request = RequestId::new();
    let start = |store: &mut ControllerStore, request, ordinal| {
        store
            .start_action("web", request, &flush, ordinal, UnixMillis::now())
            .map(|run| run.ordinal)
    };
    bind(&mut store, &workload, &workload.replicas[1])?;
    assert_eq!(start(&mut store, request, None)?, 1);

    bind(&mut store, &workload, &workload.replicas[0])?;
    assert_eq!(start(&mut store, request, None)?, 1);
    assert_eq!(start(&mut store, RequestId::new(), None)?, 0);
    assert!(start(&mut store, request, Some(1)).is_err());
    Ok(())
}

// The revision's share of traffic while its canaries wait for promotion.
fn traffic(workload: &Workload) -> Option<(RevisionId, u8)> {
    workload
        .update_status
        .as_ref()
        .and_then(UpdateStatus::split)
        .map(|split| (split.revision, split.percent))
}

#[test]
fn test_canary_traffic_holds_until_promotion_and_changes_only_while_paused() -> Result {
    let mut store = testing::store()?;
    let first = running(&mut store, spec("one", json!({"canary": 1}))?)?;
    assert!(
        store
            .set_workload_traffic("web", 50, UnixMillis::now())
            .is_err()
    );

    let updated = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec("two", json!({"canary": 1, "canary_traffic": 25}))?)?,
        UnixMillis::now(),
    )?;
    let workload = store.find_workload("web")?;
    assert_eq!(traffic(&workload), Some((updated.revision, 25)));
    // The canaries are still starting, so there is nothing to change yet.
    assert!(
        store
            .set_workload_traffic("web", 50, UnixMillis::now())
            .is_err()
    );

    succeed(&mut store, &updated, 0)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    assert_eq!(state(&store.find_workload("web")?), UpdateState::Paused);
    assert!(
        store
            .set_workload_traffic("web", 0, UnixMillis::now())
            .is_err()
    );
    assert!(
        store
            .set_workload_traffic("web", 100, UnixMillis::now())
            .is_err()
    );
    let moved = store.set_workload_traffic("web", 50, UnixMillis::now())?;
    assert_eq!(traffic(&moved), Some((updated.revision, 50)));

    let promoted = store.promote_workload("web", RequestId::new(), UnixMillis::now())?;
    assert_eq!(traffic(&promoted), None);
    Ok(())
}

#[test]
fn test_an_update_that_misses_its_progress_deadline_fails() -> Result {
    let mut store = testing::store()?;
    let update = json!({"progress_deadline_ms": 60_000});
    let first = running(&mut store, spec("one", update.clone())?)?;
    let start = UnixMillis::now();
    store.deploy_workload(
        RequestId::new(),
        Valid::create(spec("two", update)?)?,
        start,
    )?;
    store.reconcile_workload(first.id, UnixMillis::from_ms(start.as_ms() + 59_000))?;
    assert_eq!(
        state(&store.find_workload("web")?),
        UpdateState::Progressing
    );
    store.reconcile_workload(first.id, UnixMillis::from_ms(start.as_ms() + 60_000))?;
    let stuck = store.find_workload("web")?;
    assert!(
        matches!(state(&stuck), UpdateState::Failed { reason } if reason.contains("within 60000 ms"))
    );
    assert!(matches!(
        stuck.replicas[0]
            .rollout
            .as_ref()
            .map(|rollout| &rollout.phase),
        Some(UpdatePhase::Aborting { .. })
    ));
    Ok(())
}

#[test]
fn test_a_failed_update_reverts_once_to_the_healthy_revision() -> Result {
    let mut store = testing::store()?;
    let update = json!({"auto_revert": true});
    let first = running(&mut store, spec("one", update.clone())?)?;
    let updated = store.deploy_workload(
        RequestId::new(),
        Valid::create(spec("two", update)?)?,
        UnixMillis::now(),
    )?;
    let bad = updated.revision;
    succeed(&mut store, &updated, 0)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let second = store.find_workload("web")?;
    assert_eq!(rolling(&second), [1]);

    fail(&mut store, &second, 1)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let reverted = store.find_workload("web")?;
    assert_eq!(reverted.revision, first.revision);
    let status = reverted.update_status.as_ref().ok_or("no status")?;
    let reverts = status.reverts.as_ref().ok_or("no revert")?;
    assert_eq!(reverts.revision, bad);
    assert!(reverts.reason.contains("replica 1 failed"));
    // Only the replica on the bad revision goes back; the others already run
    // the healthy one.
    assert_eq!(rolling(&reverted), [0]);

    fail(&mut store, &reverted, 0)?;
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let failed = store.find_workload("web")?;
    assert!(matches!(state(&failed), UpdateState::Failed { .. }));
    assert_eq!(failed.revision, first.revision);
    Ok(())
}
