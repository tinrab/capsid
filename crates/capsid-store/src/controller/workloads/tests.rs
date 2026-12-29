use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, InstanceSpec, Name, NamedCreation, ObservedState, PreparationId,
    ReplicaId, Valid,
    run::{self, RunSource},
    time::UnixMillis,
    volume,
    workload::{AcquisitionState, Selection, UpdatePhase, UpdateStrategy},
};
use capsid_protocol::ContentDigest;
use serde_json::Value;

use crate::{
    ClaimVolumes,
    controller::workloads::{rollout::insert_launch, *},
    testing::{self, new_instance, node, valid_name},
};

#[test]
fn test_replica_updates_preserve_siblings_and_removal_cancels_every_pending_launch() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let mut workload =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let first = workload.replicas[0].clone();
    let mut second = first.clone();
    second.id = ReplicaId::new();
    second.ordinal = 1;
    second.run_request = RequestId::new();
    workload.desired_replicas = 2;
    workload.replicas.push(second.clone());
    let tx = store.connection.write()?;
    update_workload(&tx, &workload, UnixMillis::now())?;
    insert_launch(
        &tx,
        workload.id,
        &Selection {
            revision: second.revision,
            run_request: second.run_request,
        },
    )?;
    tx.commit()?;
    for replica in [&first, &second] {
        let mut run = spec()?.template.run(replica.revision);
        run.name = Name::workload_run(replica.run_request.as_uuid());
        store.begin_run(
            replica.run_request,
            run,
            RunSource::Preparation {
                preparation: PreparationId::new(),
            },
            UnixMillis::now(),
        )?;
    }
    let failure = State::Failed {
        reason: "first allocation failed".into(),
    };
    store.observe_replica(
        workload.id,
        first.id,
        &State::Pending,
        failure.clone(),
        UnixMillis::now(),
    )?;
    store.observe_replica(
        workload.id,
        second.id,
        &State::Pending,
        State::Failed {
            reason: "second allocation failed".into(),
        },
        UnixMillis::now(),
    )?;
    store.observe_replica(
        workload.id,
        first.id,
        &State::Pending,
        State::Removed,
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_workload(workload.id)?.replicas[0].state, failure);
    let deleting = store.remove_workload(
        workload.id.to_string(),
        RequestId::new(),
        false,
        UnixMillis::now(),
    )?;
    for replica in &deleting.replicas {
        assert!(matches!(
            store
                .get_run_intent(replica.run_request)?
                .ok_or("missing intent")?
                .state,
            run::State::Cancelled
        ));
        store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.finish_workload_removal(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_workload(workload.id)?.state, Lifecycle::Removed);
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let retained = store.find_workload(workload.id)?;
    assert_eq!(
        retained
            .replicas
            .iter()
            .map(|replica| replica.id)
            .collect::<Vec<_>>(),
        vec![first.id, second.id]
    );
    let record: String = store.connection.query_row(
        "SELECT record FROM workloads WHERE id = ?1",
        [workload.id],
        |row| row.get(0),
    )?;
    let record: Value = serde_json::from_str(&record)?;
    assert!(record.get("run_request").is_none() && record.get("rollout").is_none());
    Ok(())
}

fn spec() -> Result<Spec, serde_json::Error> {
    serde_json::from_value(
        serde_json::json!({"name":"web", "kind":"service", "image":"hello", "egress":"none"}),
    )
}

fn launch(store: &ControllerStore, revision: RevisionId) -> capsid_database::Result<RequestId> {
    let request: String = store.connection.query_row(
        "SELECT request FROM workload_launches WHERE revision = ?1 ORDER BY rowid DESC LIMIT 1",
        [revision],
        |row| row.get(0),
    )?;
    request
        .parse()
        .map_err(|error| StoreError::conflict(format!("invalid launch: {error}")))
}

fn bind(store: &mut ControllerStore, revision: &Revision) -> Result<Instance> {
    let request = launch(store, revision.id)?;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    let resolved: InstanceSpec = testing::small_spec(run.name.as_str());
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: ContentDigest::read(b"fixed manifest".as_slice())?,
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_instance(new_instance(request, resolved).run(NamedCreation {
            run,
            manifest: ContentDigest::read(b"fixed manifest".as_slice())?,
        }))?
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

#[test]
fn test_abort_after_promotion_restores_previous_selection_before_candidate_stop() -> Result {
    let mut store = testing::store()?;
    let first =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    let revision = store.find_workload_revision(first.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    let mut changed = spec()?;
    changed.template.launch.argv = vec!["new".into()];
    let accepted =
        store.deploy_workload(RequestId::new(), Valid::create(changed)?, UnixMillis::now())?;
    let rollout = accepted.replicas[0]
        .rollout
        .clone()
        .ok_or("rollout missing")?;
    let revision = store.find_workload_revision(rollout.selection.revision)?;
    let candidate = bind(&mut store, &revision)?;
    store.advance_rollout(
        first.id,
        first.replicas[0].id,
        &rollout,
        UpdatePhase::Switching,
        Some(candidate.id),
        UnixMillis::now(),
    )?;
    let promoted = store.find_workload("web")?.replicas[0]
        .rollout
        .clone()
        .ok_or("rollout missing")?;
    store.advance_rollout(
        first.id,
        first.replicas[0].id,
        &promoted,
        UpdatePhase::Aborting {
            reason: "lost readiness".into(),
        },
        None,
        UnixMillis::now(),
    )?;
    let restored = store.find_workload("web")?;
    assert_eq!(restored.replicas[0].revision, first.revision);
    assert_eq!(
        restored.replicas[0].run_request,
        first.replicas[0].run_request
    );
    assert_eq!(
        restored.replicas[0].state,
        State::Bound {
            instance: instance.id
        }
    );
    assert_eq!(
        store.find_instance(candidate.id)?.desired,
        DesiredState::Stopped
    );
    assert_eq!(
        store.find_instance(instance.id)?.desired,
        DesiredState::Running
    );
    Ok(())
}

#[test]
fn test_removal_retries_cannot_delete_a_later_workload_reusing_the_name() -> Result {
    let mut store = testing::store()?;
    let deploy = RequestId::new();
    let old = store.deploy_workload(deploy, Valid::create(spec()?)?, UnixMillis::now())?;
    let removal = RequestId::new();
    let deleting = store.remove_workload("web", removal, false, UnixMillis::now())?;
    store.observe_replica(
        old.id,
        old.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
        UnixMillis::now(),
    )?;
    store.finish_workload_removal(old.id, UnixMillis::now())?;
    let new =
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, UnixMillis::now())?;
    assert_ne!(old.id, new.id);
    assert_eq!(
        store
            .remove_workload("web", removal, false, UnixMillis::now())?
            .id,
        old.id
    );
    assert_eq!(
        store
            .deploy_workload(deploy, Valid::create(spec()?)?, UnixMillis::now())?
            .id,
        old.id
    );
    assert_eq!(store.find_workload("web")?, new);
    Ok(())
}

#[test]
fn test_a_new_secret_revision_rolls_the_services_that_restart_on_it() -> Result {
    let mut store = testing::store()?;
    let key = testing::keyring(&mut store)?;
    let first = store.put_secret(
        RequestId::new(),
        &key,
        "token",
        None,
        b"one",
        UnixMillis::now(),
    )?;
    let mut restarting = spec()?;
    restarting
        .template
        .launch
        .secrets
        .environment
        .insert("TOKEN".into(), "token:restart".parse()?);
    let web = store.deploy_workload(
        RequestId::new(),
        Valid::create(restarting)?,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(web.revision)?;
    let source = store.request_revision_source(revision.id)?;
    let mut resolved = testing::small_spec(revision.spec.run(revision.id).name);
    resolved.egress = revision.spec.launch.egress.policy()?;
    let manifest = ContentDigest::read(b"pinned manifest".as_slice())?;
    store.observe_revision_source(
        &source,
        AcquisitionState::Ready {
            manifest: manifest.clone(),
            resolved: Box::new(resolved),
        },
    )?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        web.id,
        web.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
        UnixMillis::now(),
    )?;
    let mut quiet = spec()?;
    quiet.template.name = valid_name("quiet");
    quiet
        .template
        .launch
        .secrets
        .files
        .insert("token".into(), "token:SIGHUP".parse()?);
    let quiet =
        store.deploy_workload(RequestId::new(), Valid::create(quiet)?, UnixMillis::now())?;

    let request = RequestId::new();
    for _ in 0..2 {
        store.put_secret(
            request,
            &key,
            "token",
            Some(first.reference),
            b"two",
            UnixMillis::now(),
        )?;
    }
    let restarted = store.find_workload("web")?;
    assert_ne!(restarted.revision, web.revision);
    assert_eq!(restarted.template_generation, web.template_generation + 1);
    assert!(restarted.replicas[0].rollout.is_some());
    assert_eq!(store.list_workload_revisions("web")?.len(), 2);
    assert_eq!(store.find_workload("quiet")?.revision, quiet.revision);

    // The new revision runs the image the old one resolved.
    let AcquisitionState::Ready {
        manifest: carried,
        resolved,
        ..
    } = store.find_revision_source(restarted.revision)?.state
    else {
        panic!("the restarted revision has no source");
    };
    assert_eq!(carried, manifest);
    let next = store.find_workload_revision(restarted.revision)?;
    assert_eq!(resolved.name, next.spec.run(next.id).name);
    Ok(())
}

fn stateful(replicas: u16) -> Result<Spec, serde_json::Error> {
    serde_json::from_value(serde_json::json!({
        "name":"db", "kind":"service", "image":"hello", "egress":"none", "replicas":replicas,
        "volumes":{"data":{"size_mib":64, "path":"/data"}},
    }))
}

#[test]
fn test_stateful_replicas_own_their_volumes_and_a_redeploy_adopts_them() -> Result {
    let mut store = testing::store()?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(stateful(2)?)?,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(workload.revision)?;
    assert_eq!(workload.update.strategy, UpdateStrategy::StopBeforeStart);
    assert!(matches!(
        store.replica_volumes(&workload, &revision.spec, 1)?,
        ClaimVolumes::Missing { existing } if existing.is_empty()
    ));

    store.create_replica_volumes(workload.id, &revision.spec, 1, node(), UnixMillis::now())?;
    store.create_replica_volumes(workload.id, &revision.spec, 1, node(), UnixMillis::now())?;
    let volumes = store.list_volumes()?;
    assert_eq!(volumes.len(), 1);
    let volume = &volumes[0];
    assert_eq!(volume.spec.name.as_str(), "db-data-1");
    assert_eq!(volume.owner.as_ref().map(|owner| owner.ordinal), Some(1));
    assert!(matches!(
        store.replica_volumes(&workload, &revision.spec, 1)?,
        ClaimVolumes::Waiting(_)
    ));

    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    let ClaimVolumes::Ready(mounts) = store.replica_volumes(&workload, &revision.spec, 1)? else {
        return Err("the claim's volume is not ready".into());
    };
    assert_eq!(mounts.len(), 1);
    assert_eq!(mounts[0].volume, volume.id);
    assert_eq!(mounts[0].target, "/data");
    assert!(matches!(
        store.remove_volume(volume.id, RequestId::new(), UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));

    store.remove_workload("db", RequestId::new(), false, UnixMillis::now())?;
    remove_replicas(&mut store, workload.id)?;
    store.finish_workload_removal(workload.id, UnixMillis::now())?;
    assert_eq!(store.find_volume(volume.id)?.state, volume::State::Ready);

    let again = store.deploy_workload(
        RequestId::new(),
        Valid::create(stateful(2)?)?,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(again.revision)?;
    assert!(matches!(
        store.replica_volumes(&again, &revision.spec, 1)?,
        ClaimVolumes::Ready(mounts) if mounts[0].volume == volume.id
    ));

    store.remove_workload("db", RequestId::new(), true, UnixMillis::now())?;
    remove_replicas(&mut store, again.id)?;
    store.finish_workload_removal(again.id, UnixMillis::now())?;
    assert_eq!(store.find_volume(volume.id)?.state, volume::State::Deleting);
    Ok(())
}

#[test]
fn test_a_stateful_workload_refuses_a_volume_name_it_does_not_own() -> Result {
    let mut store = testing::store()?;
    let foreign = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: valid_name("db-data-1"),
            size_mib: 64,
            uid: 0,
            gid: 0,
        })?,
        node(),
        UnixMillis::now(),
    )?;
    assert!(matches!(
        store.deploy_workload(
            RequestId::new(),
            Valid::create(stateful(2)?)?,
            UnixMillis::now()
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));

    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(stateful(1)?)?,
        UnixMillis::now(),
    )?;
    assert!(matches!(
        store.scale_workload("db", RequestId::new(), 2, UnixMillis::now()),
        Err(ref error) if error.category() == Category::Conflict
    ));

    // A volume made between the deploy and the replica's start blocks it.
    let revision = store.find_workload_revision(workload.revision)?;
    assert!(matches!(
        store.replica_volumes(&workload, &revision.spec, 1)?,
        ClaimVolumes::Waiting(_)
    ));
    store.remove_volume(foreign.id, RequestId::new(), UnixMillis::now())?;
    Ok(())
}

fn remove_replicas(store: &mut ControllerStore, id: WorkloadId) -> Result {
    let tx = store.connection.write()?;
    let mut workload = find(&tx, id)?;
    for replica in &mut workload.replicas {
        replica.state = State::Removed;
    }
    update_workload(&tx, &workload, UnixMillis::now())?;
    tx.commit()?;
    Ok(())
}

#[test]
fn test_a_replicas_identity_names_its_workload() -> Result {
    let mut store = testing::store()?;
    let root = testing::keyring(&mut store)?.root()?;
    let now = UnixMillis::now();
    store.maintain_identity(&root, now)?;
    let workload = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?, now)?;
    let revision = store.find_workload_revision(workload.replicas[0].revision)?;
    let replica = bind(&mut store, &revision)?;
    let certificate =
        store.issue_identity_certificate(&root, &replica, &Default::default(), now)?;
    assert!(certificate.spiffe_id.ends_with("/workload/web"));
    Ok(())
}
