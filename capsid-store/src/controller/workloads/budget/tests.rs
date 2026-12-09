use crate::testing::new_instance;
use capsid_core::testing::Result;
use capsid_model::{
    Name, NamedCreation, ObservedState, RequestId, Valid,
    time::UnixMillis,
    workload::{Budget, Spec},
};

use crate::{ControllerStore, controller::workloads::budget::*, testing};

fn spec(count: u16, disruption: serde_json::Value) -> Result<Spec> {
    Ok(serde_json::from_value(serde_json::json!({
        "name": "web", "kind": "service", "image": "mutable", "egress": "none",
        "replicas": count, "disruption": disruption,
        "update": {"strategy": "stop_before_start"},
    }))?)
}

// Creates the instance of replica `index` and binds it, running and ready.
fn bind(store: &mut ControllerStore, workload: &Workload, index: usize) -> Result<Instance> {
    let replica = &workload.replicas[index];
    let revision = store.find_workload_revision(replica.revision)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(replica.run_request.as_uuid());
    let resolved = testing::small_spec(run.name.as_str());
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

fn deploy(store: &mut ControllerStore, spec: Spec) -> Result<Workload> {
    Ok(store.deploy_workload(RequestId::new(), Valid::create(spec)?, UnixMillis::now())?)
}

fn rolling(workload: &Workload) -> usize {
    workload
        .replicas
        .iter()
        .filter(|replica| replica.rollout.is_some())
        .count()
}

fn waiting(workload: &Workload) -> usize {
    workload
        .replicas
        .iter()
        .filter(|replica| {
            replica
                .blocked
                .as_ref()
                .is_some_and(|blocked| blocked.reason.starts_with(BUDGET_REASON))
        })
        .count()
}

#[test]
fn test_allowance_counts_only_ready_replicas_against_the_budget() -> Result {
    let mut store = testing::store()?;
    let workload = deploy(
        &mut store,
        spec(3, serde_json::json!({"max_unavailable": 1}))?,
    )?;
    let mut instances = Vec::new();
    for index in 0..3 {
        instances.push(bind(&mut store, &workload, index)?);
    }
    let workload = store.find_workload("web")?;
    let allowance = store
        .workload_allowance(&workload)?
        .ok_or("the workload has a budget")?;
    assert_eq!(allowance.budget, Budget::MaxUnavailable(1));
    assert_eq!((allowance.ready, allowance.required), (3, 2));
    assert_eq!(allowance.spare(), 1);
    assert!(admit(&store.connection, &workload, &instances[0]).is_ok());

    let stopped = &instances[2];
    store.observe_instance(
        stopped.id,
        stopped.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let allowance = store
        .workload_allowance(&workload)?
        .ok_or("the workload has a budget")?;
    assert_eq!(allowance.spare(), 0);
    assert!(matches!(
        admit(&store.connection, &workload, &instances[0]),
        Err(ref error) if error.is_busy()
    ));
    // Taking down a replica that is already down costs nothing.
    let stopped = store.find_instance(stopped.id)?;
    assert!(admit(&store.connection, &workload, &stopped).is_ok());

    let unbudgeted = deploy(&mut store, spec(3, serde_json::Value::Null)?)?;
    assert_eq!(unbudgeted.disruption, None);
    assert_eq!(store.workload_allowance(&unbudgeted)?, None);
    Ok(())
}

#[test]
fn test_a_stop_first_rollout_waits_on_the_budget_and_marks_the_replicas() -> Result {
    let mut store = testing::store()?;
    let first = deploy(&mut store, spec(2, serde_json::json!({"min_ready": 2}))?)?;
    for index in 0..2 {
        bind(&mut store, &first, index)?;
    }

    let mut changed = spec(2, serde_json::json!({"min_ready": 2}))?;
    changed.template.launch.argv = vec!["replacement".into()];
    let updated = deploy(&mut store, changed.clone())?;
    assert_eq!(rolling(&updated), 0);
    store.reconcile_workload(first.id, UnixMillis::now())?;
    let held = store.find_workload("web")?;
    assert_eq!(waiting(&held), 2);

    // Loosening the budget is no template change, and lets one replica go.
    changed.disruption = Some(Budget::MinReady(1));
    let loosened = deploy(&mut store, changed)?;
    assert_eq!(loosened.revision, updated.revision);
    assert_eq!(rolling(&loosened), 1);
    store.reconcile_workload(first.id, UnixMillis::now())?;
    assert_eq!(waiting(&store.find_workload("web")?), 0);
    Ok(())
}
