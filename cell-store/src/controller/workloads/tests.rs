use cell_host::StateLayout;
use cell_model::{
    DesiredState, Instance, InstanceSpec, Name, NamedCreation, NodeId, ObservedState,
    OperationKind, PreparationId, ReplicaId, Source, Valid,
    ledger::{Limits, Query, Writer},
    run::{RunSource, RunStage},
    time::{BootTime, UnixMillis},
    workload::{AcquisitionState, MAX_WORKLOADS, Placement, Selection, UpdatePhase},
};
use serde_json::{Value, json};

use super::{rollout::insert_launch, scaling::desired, *};
use crate::{
    Authority, NewInstance,
    controller::ledgers::record_event,
    testing::{self, Result, valid_name},
};

#[test]
fn test_declaration_mounts_match_local_or_cluster_storage_before_acceptance() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let local = store.create_volume(
        RequestId::new(),
        Valid::create(cell_model::volume::Spec {
            runtime: Default::default(),
            filesystem: cell_model::volume::Filesystem::Ext4,
            name: valid_name("local"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
    )?;
    store.observe_volume(local.id, cell_model::volume::State::Ready)?;
    let mut definition = spec()?;
    definition.template.placement = Placement::Cluster {
        labels: Default::default(),
    };
    definition.template.launch.mounts = vec![cell_model::VolumeMountRequest {
        volume: local.id.to_string(),
        target: "/data".into(),
        read_only: false,
    }];
    assert!(matches!(
        store.deploy_workload(RequestId::new(), Valid::create(definition.clone())?),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.list_workloads()?.is_empty());
    let remote = store.create_volume_on(
        RequestId::new(),
        Valid::create(cell_model::volume::Spec {
            name: valid_name("remote"),
            ..local.spec
        })?,
        Some(NodeId::new()),
    )?;
    store.observe_volume(remote.id, cell_model::volume::State::Ready)?;
    definition.template.launch.mounts[0].volume = remote.id.to_string();
    definition.template.placement = Placement::Local;
    assert!(matches!(
        store.deploy_workload(RequestId::new(), Valid::create(definition.clone())?),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.list_workloads()?.is_empty());
    definition.template.placement = Placement::Cluster {
        labels: Default::default(),
    };
    store.deploy_workload(RequestId::new(), Valid::create(definition)?)?;
    assert_eq!(store.list_workloads()?.len(), 1);
    Ok(())
}

#[test]
fn test_replica_updates_preserve_siblings_and_removal_cancels_every_pending_launch() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let mut workload = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let first = workload.replicas[0].clone();
    let mut second = first.clone();
    second.id = ReplicaId::new();
    second.ordinal = 1;
    second.run_request = RequestId::new();
    workload.desired_replicas = 2;
    workload.replicas.push(second.clone());
    let tx = store.connection.write()?;
    save(&tx, &workload)?;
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
        )?;
    }
    let failure = State::Failed {
        reason: "first allocation failed".into(),
    };
    store.observe_replica(workload.id, first.id, &State::Pending, failure.clone())?;
    store.observe_replica(
        workload.id,
        second.id,
        &State::Pending,
        State::Failed {
            reason: "second allocation failed".into(),
        },
    )?;
    store.observe_replica(workload.id, first.id, &State::Pending, State::Removed)?;
    assert_eq!(store.find_workload(workload.id)?.replicas[0].state, failure);
    let deleting = store.remove_workload(&workload.id.to_string(), RequestId::new())?;
    for replica in &deleting.replicas {
        assert!(matches!(
            store
                .get_run_intent(replica.run_request)?
                .ok_or("missing intent")?
                .state,
            cell_model::run::State::Cancelled
        ));
        store.observe_replica(workload.id, replica.id, &replica.state, State::Removed)?;
    }
    store.finish_workload_removal(workload.id)?;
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
        "SELECT record FROM workloads WHERE id=?1",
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

fn launch(store: &ControllerStore, revision: RevisionId) -> Result<RequestId, StoreError> {
    let request: String = store.connection.query_row(
        "SELECT request FROM workload_launches WHERE revision=?1 ORDER BY rowid DESC LIMIT 1",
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
            template: None,
            manifest: cell_protocol::ContentDigest::read(b"fixed manifest".as_slice())?,
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_instance(NewInstance::new(request, resolved).run(NamedCreation {
            run,
            manifest: cell_protocol::ContentDigest::read(b"fixed manifest".as_slice())?,
        }))?
        .instance;
    store.observe_instance(
        created.id,
        created.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;
    Ok(store.find_instance(created.id)?)
}

#[test]
fn test_operator_removal_without_a_serialized_source_preserves_its_operation_source() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let first = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let revision = store.find_workload_revision(first.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    let deleting = store.remove_workload("web", RequestId::new())?;
    let State::Deleting { stop, .. } = deleting.replicas[0].state else {
        return Err("missing deletion".into());
    };
    store.connection.execute_unreplicated(
        "UPDATE operations SET record=json_remove(record,'$.source') WHERE request=?1",
        [stop.to_string()],
    )?;
    assert_eq!(store.remove_workload("web", RequestId::new())?, deleting);
    let operation = store.find_operation(store.find_instance(instance.id)?.operation)?;
    assert!(operation.source.is_operator());
    Ok(())
}

#[test]
fn test_manual_stop_and_rollout_stop_remain_distinct_without_automatic_restart() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let first = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let revision = store.find_workload_revision(first.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(store.manually_stopped(&store.find_instance(instance.id)?)?);
    let mut changed = spec()?;
    changed.template.launch.argv = vec!["new".into()];
    assert!(matches!(
        store.deploy_workload(RequestId::new(), Valid::create(changed)?),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.list_workload_revisions("web")?.len(), 1);
    store.service_request(instance.id, RequestId::new(), OperationKind::Stop)?;
    assert!(!store.manually_stopped(&store.find_instance(instance.id)?)?);
    Ok(())
}

#[test]
fn test_abort_after_promotion_restores_previous_selection_before_candidate_stop() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let first = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let revision = store.find_workload_revision(first.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    let mut changed = spec()?;
    changed.template.launch.argv = vec!["new".into()];
    let accepted = store.deploy_workload(RequestId::new(), Valid::create(changed)?)?;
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
fn test_concurrent_update_receipts_share_one_candidate_and_preserve_the_serving_launch() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first_request = RequestId::new();
    let first = store.deploy_workload(first_request, Valid::create(spec()?)?)?;
    let original = store.find_workload_revision(first.revision)?;
    let instance = bind(&mut store, &original)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    let mut updated = spec()?;
    updated.template.launch.argv = vec!["new-command".into()];
    let request = RequestId::new();
    let accepted = store.deploy_workload(request, Valid::create(updated.clone())?)?;
    let rollout = accepted.replicas[0].rollout.as_ref().ok_or("no rollout")?;
    assert_eq!(accepted.replicas[0].revision, first.revision);
    assert_eq!(accepted.revision, rollout.selection.revision);
    assert_eq!(
        accepted.replicas[0].run_request,
        first.replicas[0].run_request
    );
    assert_ne!(rollout.selection.revision, first.revision);
    assert_eq!(
        publisher(&store.connection, rollout.selection.run_request)?,
        Some(first.id)
    );
    assert_eq!(
        store.deploy_workload(RequestId::new(), Valid::create(updated.clone())?)?,
        accepted
    );
    assert_eq!(store.list_workload_revisions("web")?.len(), 2);
    let selection = desired(&accepted);
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store.deploy_workload(request, Valid::create(updated)?)?,
        accepted
    );
    assert_eq!(store.get_workload_selection(request)?, Some(selection));
    assert_eq!(
        store.get_workload_selection(first_request)?,
        Some(desired(&first))
    );
    Ok(())
}

#[test]
fn test_rollback_reuses_definition_but_allocates_a_new_launch_and_replay_cannot_roll_again()
-> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let first = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let original = store.find_workload_revision(first.revision)?;
    let old = bind(&mut store, &original)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound { instance: old.id },
    )?;
    let mut input = spec()?;
    input.template.launch.argv = vec!["updated".into()];
    let accepted = store.deploy_workload(RequestId::new(), Valid::create(input)?)?;
    let rollout = accepted.replicas[0].rollout.clone().ok_or("no rollout")?;
    let revision = store.find_workload_revision(rollout.selection.revision)?;
    let replacement = bind(&mut store, &revision)?;
    store.advance_rollout(
        first.id,
        first.replicas[0].id,
        &rollout,
        UpdatePhase::Succeeded,
        Some(replacement.id),
    )?;
    let request = RequestId::new();
    let accepted = store.rollback_workload("web", request, first.revision)?;
    let selection = accepted.replicas[0]
        .rollout
        .as_ref()
        .ok_or("rollback missing")?
        .selection
        .clone();
    assert_eq!(selection.revision, first.revision);
    assert_ne!(selection.run_request, first.replicas[0].run_request);
    assert_eq!(accepted.replicas[0].revision, revision.id);
    assert_eq!(accepted.revision, first.revision);
    assert_eq!(
        store.rollback_workload("web", request, first.revision)?,
        accepted
    );
    assert_eq!(store.list_workload_revisions("web")?.len(), 2);
    assert!(store.list_workload_images()?.contains(&old.spec.image));
    assert!(matches!(
        store.request_operation(old.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn test_removal_cancels_candidate_acquisition_before_a_paused_rollout_can_create_it() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let first = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let original = store.find_workload_revision(first.revision)?;
    let old = bind(&mut store, &original)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound { instance: old.id },
    )?;
    let mut input = spec()?;
    input.template.launch.argv = vec!["updated".into()];
    let accepted = store.deploy_workload(RequestId::new(), Valid::create(input)?)?;
    let selection = accepted.replicas[0]
        .rollout
        .as_ref()
        .ok_or("rollout missing")?
        .selection
        .clone();
    let revision = store.find_workload_revision(selection.revision)?;
    store.begin_run(
        selection.run_request,
        revision.spec.run(revision.id),
        RunSource::Preparation {
            preparation: PreparationId::new(),
        },
    )?;
    let source = store.request_revision_source(revision.id)?;
    let state = AcquisitionState::Acquiring {
        source: RunSource::Preparation {
            preparation: PreparationId::new(),
        },
        stage: RunStage::Preparing,
    };
    store.observe_revision_source(&source, state.clone())?;
    assert_eq!(
        store.request_revision_source(revision.id)?.request_id,
        source.request_id
    );
    assert_eq!(store.find_revision_source(revision.id)?.state, state);
    store.remove_workload("web", RequestId::new())?;
    assert_eq!(
        store
            .get_run_intent(selection.run_request)?
            .ok_or("intent missing")?
            .state,
        cell_model::run::State::Cancelled
    );
    assert!(store.list_pending_runs()?.is_empty());
    assert_eq!(store.find_instance(old.id)?.desired, DesiredState::Stopped);
    Ok(())
}

#[test]
fn test_publisher_ownership_and_memory_survive_deleting_until_removed() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let mut definition = spec()?;
    definition
        .template
        .launch
        .published_ports
        .push("8080:80".parse()?);
    let request = RequestId::new();
    let workload = store.deploy_workload(request, Valid::create(definition.clone())?)?;
    let revision = store.find_workload_revision(workload.revision)?;
    assert_eq!(
        publisher(&store.connection, launch(&store, revision.id)?)?,
        Some(workload.id)
    );
    assert_eq!(publisher(&store.connection, RequestId::new())?, None);
    assert_eq!(store.publication_memory_mib()?, PUBLISHER_MEMORY_MIB);
    let deleting = store.remove_workload("web", RequestId::new())?;
    assert_eq!(store.publication_memory_mib()?, PUBLISHER_MEMORY_MIB);
    store.observe_replica(
        workload.id,
        workload.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
    )?;
    store.finish_workload_removal(workload.id)?;
    assert_eq!(store.publication_memory_mib()?, 0);
    assert_eq!(
        store
            .replay_deploy_workload(request, &definition)?
            .ok_or("deployment receipt missing")?
            .id,
        workload.id
    );
    Ok(())
}

#[test]
fn test_equivalent_reapply_and_lost_response_survive_reopen_without_new_revision() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().controller_db();
    let id = RequestId::new();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let first = store.deploy_workload(id, Valid::create(spec()?)?)?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(first, store.deploy_workload(id, Valid::create(spec()?)?)?);
    assert_eq!(
        first,
        store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?
    );
    assert_eq!(store.list_workloads()?.len(), 1);
    let count: i64 =
        store
            .connection
            .query_row("SELECT COUNT(*) FROM workload_revisions", [], |row| {
                row.get(0)
            })?;
    assert_eq!(count, 1);
    Ok(())
}

#[test]
fn test_changed_input_and_action_conflicts_preserve_the_original_definition() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store =
        ControllerStore::open(&Authority::isolated(&directory.path().controller_db())?)?;
    let id = RequestId::new();
    let first = store.deploy_workload(id, Valid::create(spec()?)?)?;
    let mut changed = spec()?;
    changed.template.launch.source = Source::Image("other".into());
    assert!(matches!(
        store.deploy_workload(id, Valid::create(changed.clone())?),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.remove_workload("web", id),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.find_workload("web")?, first);
    let updated = store.deploy_workload(RequestId::new(), Valid::create(changed)?)?;
    assert_ne!(updated.revision, first.revision);
    assert_eq!(store.get_workload_selection(id)?, Some(desired(&first)));
    assert!(matches!(updated.replicas[0].state, State::Retiring { .. }));
    Ok(())
}

#[test]
fn test_removal_retries_cannot_delete_a_later_workload_reusing_the_name() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store =
        ControllerStore::open(&Authority::isolated(&directory.path().controller_db())?)?;
    let deploy = RequestId::new();
    let old = store.deploy_workload(deploy, Valid::create(spec()?)?)?;
    let removal = RequestId::new();
    let deleting = store.remove_workload("web", removal)?;
    store.observe_replica(
        old.id,
        old.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
    )?;
    store.finish_workload_removal(old.id)?;
    let new = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    assert_ne!(old.id, new.id);
    assert_eq!(store.remove_workload("web", removal)?.id, old.id);
    assert_eq!(
        store.deploy_workload(deploy, Valid::create(spec()?)?)?.id,
        old.id
    );
    assert_eq!(store.find_workload("web")?, new);
    Ok(())
}

#[test]
fn test_admission_limit_counts_live_declarations_and_does_not_bind_rejected_requests() -> Result {
    let directory = tempfile::tempdir()?;
    let mut store =
        ControllerStore::open(&Authority::isolated(&directory.path().controller_db())?)?;
    for index in 0..MAX_WORKLOADS {
        let mut input = spec()?;
        input.template.name = format!("service-{index}");
        store.deploy_workload(RequestId::new(), Valid::create(input)?)?;
    }
    let request = RequestId::new();
    assert!(matches!(
        store.deploy_workload(request, Valid::create(spec()?)?),
        Err(StoreError::Busy(_))
    ));
    let deleting = store.remove_workload("service-0", RequestId::new())?;
    assert!(matches!(
        store.deploy_workload(request, Valid::create(spec()?)?),
        Err(StoreError::Busy(_))
    ));
    store.observe_replica(
        deleting.id,
        deleting.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
    )?;
    store.finish_workload_removal(deleting.id)?;
    let accepted = store.deploy_workload(request, Valid::create(spec()?)?)?;
    assert_eq!(store.list_workloads()?.len(), MAX_WORKLOADS);
    assert_eq!(
        store.deploy_workload(request, Valid::create(spec()?)?)?,
        accepted
    );
    Ok(())
}

#[test]
fn test_removal_cancels_pending_acquisition_in_the_same_commit_before_reconciliation() -> Result {
    let directory = tempfile::tempdir()?;
    let path = directory.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let workload = store.deploy_workload(RequestId::new(), Valid::create(spec()?)?)?;
    let revision = store.find_workload_revision(workload.revision)?;
    store.begin_run(
        launch(&store, revision.id)?,
        revision.spec.run(revision.id),
        RunSource::Preparation {
            preparation: PreparationId::new(),
        },
    )?;
    store.remove_workload("web", RequestId::new())?;
    drop(store);
    let store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let intent = store
        .get_run_intent(launch(&store, revision.id)?)?
        .ok_or("pending child disappeared")?;
    assert_eq!(intent.state, cell_model::run::State::Cancelled);
    assert!(store.list_pending_runs()?.is_empty());
    Ok(())
}

#[test]
fn test_events_record_replacements_and_removal_in_the_workload_ledger() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let mut definition = spec()?;
    definition.template.events = true;
    let mut workload = store.deploy_workload(RequestId::new(), Valid::create(definition)?)?;
    let ledger = store.find_ledger("web-events")?;
    assert_eq!(ledger.next, 1);
    let committed = UnixMillis::from_ms(1_234);
    testing::fix_clock(
        &store,
        BootTime {
            boot_id: "boot".into(),
            ms: 5,
        },
        committed,
    );
    let (first, second) = (InstanceId::new(), InstanceId::new());
    for instance in [first, second] {
        workload.replicas[0].state = State::Bound { instance };
        let tx = store.connection.write()?;
        save(&tx, &workload)?;
        tx.commit()?;
    }
    workload.replicas.clear();
    let tx = store.connection.write()?;
    save(&tx, &workload)?;
    tx.commit()?;
    let entries = store.read_ledger(ledger.id, Query::default())?.entries;
    let kinds: Vec<_> = entries
        .iter()
        .map(|entry| entry.data["kind"].clone())
        .collect();
    assert_eq!(
        kinds,
        [json!("replica"), json!("replica"), json!("replica_removed")]
    );
    assert_eq!(entries[0].data["instance"], json!(first));
    assert_eq!(entries[1].data["instance"], json!(second));
    assert!(entries.iter().all(|entry| {
        entry.writer == Writer::Controller && entry.committed_ms == committed.as_ms()
    }));
    Ok(())
}

#[test]
fn test_a_full_events_ledger_drops_its_oldest_entries_instead_of_failing() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&Authority::isolated(&root.path().controller_db())?)?;
    let ledger = store.create_ledger(
        RequestId::new(),
        Valid::create(cell_model::ledger::Spec {
            name: valid_name("small"),
            limits: Limits {
                entries: 10,
                ..Default::default()
            },
        })?,
    )?;
    let tx = store.connection.write()?;
    for index in 0..25 {
        record_event(&tx, "small", json!(index), UnixMillis::from_ms(1))?;
    }
    tx.commit()?;
    let page = store.read_ledger(ledger.id, Query::default())?;
    let retained: Vec<_> = page
        .entries
        .iter()
        .map(|entry| entry.data.clone())
        .collect();
    assert!(retained.len() <= 10 && retained.last() == Some(&json!(24)));
    let snapshot = page.snapshot.ok_or("truncation left no snapshot")?;
    assert_eq!(snapshot.data, json!({ "kind": "truncated" }));
    assert_eq!(snapshot.index + 1, page.entries[0].index);
    Ok(())
}
