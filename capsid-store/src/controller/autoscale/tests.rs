use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    Valid,
    profile::{Ceiling, LimitsUpdate, PolicyUpdate, ProfileUpdate},
    time::UnixMillis,
    workload::{Spec, State},
};

use crate::{controller::autoscale::*, scope::Scope, testing};

fn spec() -> Result<Spec, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"name":"web","kind":"service","image":"fixture","egress":"none","published_ports":["8080:80"],"autoscale":{}}),
    )
}

fn scale(
    store: &mut ControllerStore,
    read: &Workload,
    control: &Control,
    target: u16,
) -> Result<Scaled> {
    let measured = Measured {
        waiting: 0,
        active: 9,
        ..Measured::default()
    };
    Ok(store.scale_automatically(
        read,
        control,
        target,
        measured,
        &BTreeMap::new(),
        UnixMillis::now(),
    )?)
}

#[test]
fn test_manual_scale_replay_cannot_pause_resumed_policy_and_stale_proposal_is_fenced() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let stale = store.get_autoscale(original.id)?.ok_or("missing policy")?;
    let manual = RequestId::new();
    store.scale_workload("web", manual, 1, UnixMillis::now())?;
    assert!(matches!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Paused { .. }
    ));
    let resume = Mutation {
        request_id: RequestId::new(),
        action: Action::Resume,
    };
    store.put_autoscale("web", &resume, UnixMillis::now())?;
    store.scale_workload("web", manual, 1, UnixMillis::now())?;
    assert_eq!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Active
    );
    assert_eq!(scale(&mut store, &original, &stale, 2)?, Scaled::Superseded);
    assert_eq!(store.find_workload("web")?.desired_replicas, 1);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Active
    );
    store.put_autoscale("web", &resume, UnixMillis::now())?;
    assert_eq!(store.find_workload("web")?.revision, original.revision);
    Ok(())
}

#[test]
fn test_automatic_decision_and_deployment_reapply_preserve_count_and_revision() -> Result {
    let mut store = testing::store()?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let control = store.get_autoscale(original.id)?.ok_or("missing policy")?;
    assert!(scale(&mut store, &original, &control, 3).is_err());
    assert_eq!(scale(&mut store, &original, &control, 2)?, Scaled::Applied);
    let selected = store.find_workload("web")?;
    assert_eq!(selected.desired_replicas, 2);
    let decision = store
        .get_autoscale(original.id)?
        .ok_or("missing policy")?
        .last_decision
        .ok_or("missing decision")?;
    assert_eq!(decision.previous_replicas, 1);
    assert_eq!(
        store
            .get_workload_selection(decision.request_id)?
            .ok_or("missing receipt")?
            .replicas,
        2
    );
    assert_eq!(
        store
            .deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?
            .desired_replicas,
        2
    );
    assert_eq!(store.find_workload("web")?.revision, original.revision);
    Ok(())
}

#[test]
fn test_a_project_finds_the_automatic_decisions_of_its_workloads() -> Result {
    let mut store = testing::store()?;
    let team = testing::project(&mut store, "team")?;
    store.set_scope(Scope::Project(team));
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let control = store.get_autoscale(original.id)?.ok_or("missing policy")?;

    // The control actor acts in every project.
    store.set_scope(Scope::All);
    assert_eq!(scale(&mut store, &original, &control, 2)?, Scaled::Applied);
    store.set_scope(Scope::Project(team));
    let decision = store
        .get_autoscale(original.id)?
        .and_then(|control| control.last_decision)
        .ok_or("missing decision")?;
    let selection = store.get_workload_selection(decision.request_id)?;
    assert_eq!(selection.ok_or("missing receipt")?.replicas, 2);
    Ok(())
}

#[test]
fn test_manual_zero_policy_replacement_and_disable_preserve_operator_ownership() -> Result {
    let mut store = testing::store()?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    store.scale_workload("web", RequestId::new(), 0, UnixMillis::now())?;
    assert_eq!(
        store
            .deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?
            .desired_replicas,
        0
    );
    assert!(
        store
            .put_autoscale(
                "web",
                &Mutation {
                    request_id: RequestId::new(),
                    action: Action::Resume
                },
                UnixMillis::now()
            )
            .is_err()
    );
    let mut changed = spec()?;
    changed
        .autoscale
        .as_mut()
        .ok_or("missing policy")?
        .max_replicas = 3;
    let replaced = store.deploy_workload(
        RequestId::new(),
        Valid::create(changed.clone())?,
        UnixMillis::now(),
    )?;
    assert_eq!(replaced.revision, original.revision);
    assert_eq!(replaced.desired_replicas, 1);
    assert!(matches!(
        store
            .get_autoscale(original.id)?
            .ok_or("missing policy")?
            .mode,
        Mode::Paused { .. }
    ));
    changed.autoscale = None;
    store.deploy_workload(RequestId::new(), Valid::create(changed)?, UnixMillis::now())?;
    assert!(store.get_autoscale(original.id)?.is_none());
    assert_eq!(store.find_workload("web")?.revision, original.revision);
    Ok(())
}

#[test]
fn test_policy_receipts_keep_original_target_after_name_reuse() -> Result {
    let mut store = testing::store()?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let pause = Mutation {
        request_id: RequestId::new(),
        action: Action::Pause,
    };
    store.put_autoscale("web", &pause, UnixMillis::now())?;
    let deleting = store.remove_workload("web", RequestId::new(), false, UnixMillis::now())?;
    for replica in &deleting.replicas {
        store.observe_replica(
            original.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.finish_workload_removal(original.id, UnixMillis::now())?;
    let next =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    assert_ne!(next.id, original.id);
    assert_eq!(
        store.put_autoscale("web", &pause, UnixMillis::now())?.id,
        original.id
    );
    assert_eq!(
        store.get_autoscale(next.id)?.ok_or("missing policy")?.mode,
        Mode::Active
    );
    assert!(
        store
            .put_autoscale(
                "web",
                &Mutation {
                    action: Action::Resume,
                    ..pause
                },
                UnixMillis::now()
            )
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_replica_ceiling_refuses_deploys_and_scales_and_holds_the_autoscaler() -> Result {
    let mut store = testing::store()?;
    let team = testing::limited_project(&mut store, "team", Vec::new())?;
    let plan = ProfileUpdate {
        limits: LimitsUpdate {
            ceilings: vec![(Ceiling::WorkloadReplicas, Some(1))],
            ..LimitsUpdate::default()
        },
        policy: PolicyUpdate {
            host_ports: Some(Some("8000-8999".parse()?)),
            ..PolicyUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name("team"), &plan)?;
    store.set_scope(Scope::Project(team.id));
    // The policy may grow to two replicas, past the ceiling.
    assert!(
        store
            .deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())
            .is_err()
    );

    let raised = ProfileUpdate {
        limits: LimitsUpdate {
            ceilings: vec![(Ceiling::WorkloadReplicas, Some(2))],
            ..LimitsUpdate::default()
        },
        ..ProfileUpdate::default()
    };
    store.put_profile(None, &testing::valid_name("team"), &raised)?;
    let original =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    store.restrict_project(&LimitsUpdate {
        ceilings: vec![(Ceiling::WorkloadReplicas, Some(1))],
        ..LimitsUpdate::default()
    })?;
    let control = store.get_autoscale(original.id)?.ok_or("missing policy")?;
    let held = scale(&mut store, &original, &control, 2)?;
    assert!(
        matches!(&held, Scaled::Refused(reason) if reason.contains("restricts workload_replicas to 1")),
        "{held:?}"
    );
    assert_eq!(store.find_workload("web")?.desired_replicas, 1);
    assert!(
        store
            .scale_workload("web", RequestId::new(), 2, UnixMillis::now())
            .is_err()
    );
    Ok(())
}
