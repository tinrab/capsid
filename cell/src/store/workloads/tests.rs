use super::*;

#[test]
fn declaration_mounts_match_local_or_cluster_storage_before_acceptance()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let local = store.create_volume(
        RequestId::new(),
        crate::volume::VolumeSpec {
            filesystem: crate::volume::Filesystem::Ext4,
            name: "local".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
    )?;
    store.observe_volume(local.id, crate::volume::VolumeState::Ready)?;
    let mut definition = spec()?;
    definition.placement = crate::workload::Placement::Cluster {
        labels: Default::default(),
    };
    definition.mounts = vec![crate::volume::MountRequest {
        volume: local.id.to_string(),
        target: "/data".into(),
        read_only: false,
    }];
    assert!(matches!(
        store.deploy_workload(RequestId::new(), definition.clone()),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.workloads()?.is_empty());
    let remote = store.create_volume_on(
        RequestId::new(),
        crate::volume::VolumeSpec {
            name: "remote".into(),
            ..local.spec
        },
        Some(crate::domain::NodeId::new()),
    )?;
    store.observe_volume(remote.id, crate::volume::VolumeState::Ready)?;
    definition.mounts[0].volume = remote.id.to_string();
    definition.placement = crate::workload::Placement::Local;
    assert!(matches!(
        store.deploy_workload(RequestId::new(), definition.clone()),
        Err(StoreError::Conflict(_))
    ));
    assert!(store.workloads()?.is_empty());
    definition.placement = crate::workload::Placement::Cluster {
        labels: Default::default(),
    };
    store.deploy_workload(RequestId::new(), definition)?;
    assert_eq!(store.workloads()?.len(), 1);
    Ok(())
}

#[test]
fn replica_updates_preserve_siblings_and_removal_cancels_every_pending_launch()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let mut workload = store.deploy_workload(RequestId::new(), spec()?)?;
    let first = workload.replicas[0].clone();
    let mut second = first.clone();
    second.id = crate::domain::ReplicaId::new();
    second.ordinal = 1;
    second.run_request = RequestId::new();
    workload.desired_replicas = 2;
    workload.replicas.push(second.clone());
    let tx = store.connection.transaction()?;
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
        let mut run = spec()?.run(replica.revision);
        run.name = format!("wl-{}", replica.run_request);
        store.begin_run(
            replica.run_request,
            run,
            crate::domain::RunSource::Preparation {
                preparation: crate::domain::PreparationId::new(),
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
    assert_eq!(
        store.workload(&workload.id.to_string())?.replicas[0].state,
        failure
    );
    let deleting = store.remove_workload(&workload.id.to_string(), RequestId::new())?;
    for replica in &deleting.replicas {
        assert!(matches!(
            store
                .run_intent(replica.run_request)?
                .ok_or("missing intent")?
                .state,
            crate::domain::RunState::Cancelled
        ));
        store.observe_replica(workload.id, replica.id, &replica.state, State::Removed)?;
    }
    store.finish_workload_removal(workload.id)?;
    assert_eq!(
        store.workload(&workload.id.to_string())?.state,
        Lifecycle::Removed
    );
    drop(store);
    let store = ControllerStore::open(&path)?;
    let retained = store.workload(&workload.id.to_string())?;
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
        [workload.id.to_string()],
        |row| row.get(0),
    )?;
    let record: serde_json::Value = serde_json::from_str(&record)?;
    assert!(record.get("run_request").is_none() && record.get("rollout").is_none());
    Ok(())
}

#[test]
fn schema_sixteen_migration_preserves_launch_rollout_manual_stop_and_receipt_identity()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let receipt = RequestId::new();
    let original = store.deploy_workload(receipt, spec()?)?;
    let revision = store.workload_revision(original.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        original.id,
        original.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    let mut next = spec()?;
    next.command = vec!["replacement".into()];
    let accepted = store.deploy_workload(RequestId::new(), next)?;
    store.request(
        instance.id,
        RequestId::new(),
        crate::domain::OperationKind::Stop,
    )?;
    let before = store.get(&instance.id.to_string())?;
    let replica = accepted.replicas[0].clone();
    let legacy = serde_json::json!({"id":accepted.id,"name":accepted.name,"revision":replica.revision,
            "run_request":replica.run_request,"rollout":replica.rollout,"managed_publications":true,"state":replica.state});
    store.connection.execute(
        "UPDATE workloads SET record=?1 WHERE id=?2",
        params![serde_json::to_string(&legacy)?, accepted.id.to_string()],
    )?;
    store.connection.pragma_update(None, "user_version", 16)?;
    store
        .connection
        .execute_batch("DROP TABLE controller_authority_cursor")?;
    drop(store);
    // Schema 16 predates independent accepted history.
    std::fs::remove_file(super::super::authority::journal_path(&path))?;
    let store = ControllerStore::open(&path)?;
    let migrated = store.workload("web")?;
    assert_eq!(migrated.id, original.id);
    assert_eq!(migrated.replicas.len(), 1);
    assert_eq!(migrated.replicas[0].run_request, replica.run_request);
    assert_eq!(migrated.replicas[0].state, replica.state);
    assert_eq!(migrated.replicas[0].rollout, replica.rollout);
    assert_eq!(
        serde_json::to_value(store.get(&instance.id.to_string())?)?,
        serde_json::to_value(&before)?
    );
    assert!(store.manually_stopped(&before)?);
    assert_eq!(store.workload_selection(receipt)?, Some(desired(&original)));
    let migrated_id = migrated.replicas[0].id;
    drop(store);
    assert_eq!(
        ControllerStore::open(&path)?.workload("web")?.replicas[0].id,
        migrated_id
    );
    Ok(())
}

#[test]
fn schema_sixteen_without_rollout_preserves_configured_drain_policy()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let mut definition = spec()?;
    definition.update.drain_timeout_ms = 13_456;
    let original = store.deploy_workload(RequestId::new(), definition)?;
    let replica = &original.replicas[0];
    let legacy = serde_json::json!({"id":original.id,"name":original.name,
            "revision":replica.revision,"run_request":replica.run_request,"state":replica.state,
            "managed_publications":true});
    store.connection.execute(
        "UPDATE workloads SET record=?1",
        [serde_json::to_string(&legacy)?],
    )?;
    store.connection.pragma_update(None, "user_version", 16)?;
    store
        .connection
        .execute_batch("DROP TABLE controller_authority_cursor")?;
    drop(store);
    // Schema 16 predates independent accepted history.
    std::fs::remove_file(super::super::authority::journal_path(&path))?;
    let mut store = ControllerStore::open(&path)?;
    let migrated = store.workload("web")?;
    assert_eq!(migrated.update, original.update);
    let retired = store.scale_workload("web", RequestId::new(), 0)?;
    assert!(matches!(
        retired.replicas[0].state,
        State::Retiring {
            drain_timeout_ms: 13_456,
            ..
        }
    ));
    Ok(())
}

#[test]
fn invalid_legacy_record_rolls_back_the_entire_migration_and_schema_version()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let workload = store.deploy_workload(RequestId::new(), spec()?)?;
    let bad=serde_json::json!({"id":workload.id,"name":"web","revision":workload.revision,"state":{"kind":"invalid"}}).to_string();
    store
        .connection
        .execute("UPDATE workloads SET record=?1", [&bad])?;
    store.connection.pragma_update(None, "user_version", 16)?;
    store
        .connection
        .execute_batch("DROP TABLE controller_authority_cursor")?;
    drop(store);
    // Schema 16 predates independent accepted history.
    std::fs::remove_file(super::super::authority::journal_path(&path))?;
    assert!(ControllerStore::open(&path).is_err());
    let connection = Connection::open(&path)?;
    assert_eq!(
        connection.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
        16
    );
    assert_eq!(
        connection.query_row("SELECT record FROM workloads", [], |row| row
            .get::<_, String>(0))?,
        bad
    );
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
        [revision.to_string()],
        |row| row.get(0),
    )?;
    request
        .parse()
        .map_err(|error| StoreError::Conflict(format!("invalid launch: {error}")))
}

fn bind(
    store: &mut ControllerStore,
    revision: &Revision,
) -> Result<crate::domain::Instance, Box<dyn std::error::Error>> {
    let request = launch(store, revision.id)?;
    let mut run = revision.spec.run(revision.id);
    run.name = format!("wl-{request}");
    let resolved: crate::domain::InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":run.name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
    )?;
    let source = store.request_revision_source(revision.id)?;
    store.observe_revision_source(
        &source,
        crate::workload::AcquisitionState::Ready {
            template: None,
            manifest: cell_image::ContentDigest::read(b"fixed manifest".as_slice())?,
            resolved: Box::new(resolved.clone()),
        },
    )?;
    let created = store
        .create_run(
            request,
            crate::domain::NamedCreation {
                run,
                manifest: cell_image::ContentDigest::read(b"fixed manifest".as_slice())?,
            },
            resolved,
        )?
        .instance;
    store.observe(
        created.id,
        created.attempt,
        crate::domain::ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;
    Ok(store.get(&created.id.to_string())?)
}

#[test]
fn upgraded_legacy_delegated_removal_preserves_its_existing_operation_source()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let first = store.deploy_workload(RequestId::new(), spec()?)?;
    let revision = store.workload_revision(first.revision)?;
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
    store.connection.execute(
        "UPDATE operations SET record=json_remove(record,'$.source') WHERE request=?1",
        [stop.to_string()],
    )?;
    assert_eq!(store.remove_workload("web", RequestId::new())?, deleting);
    let operation = store.operation(store.get(&instance.id.to_string())?.operation)?;
    assert!(operation.source.is_operator());
    Ok(())
}

#[test]
fn manual_stop_and_rollout_stop_remain_distinct_without_automatic_restart()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let first = store.deploy_workload(RequestId::new(), spec()?)?;
    let revision = store.workload_revision(first.revision)?;
    let instance = bind(&mut store, &revision)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: instance.id,
        },
    )?;
    store.request(
        instance.id,
        RequestId::new(),
        crate::domain::OperationKind::Stop,
    )?;
    assert!(store.manually_stopped(&store.get(&instance.id.to_string())?)?);
    let mut changed = spec()?;
    changed.command = vec!["new".into()];
    assert!(matches!(
        store.deploy_workload(RequestId::new(), changed),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.workload_revisions("web")?.len(), 1);
    store.service_request(
        instance.id,
        RequestId::new(),
        crate::domain::OperationKind::Stop,
    )?;
    assert!(!store.manually_stopped(&store.get(&instance.id.to_string())?)?);
    Ok(())
}

#[test]
fn abort_after_promotion_restores_previous_selection_before_candidate_stop()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let first = store.deploy_workload(RequestId::new(), spec()?)?;
    let revision = store.workload_revision(first.revision)?;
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
    changed.command = vec!["new".into()];
    let accepted = store.deploy_workload(RequestId::new(), changed)?;
    let rollout = accepted.replicas[0]
        .rollout
        .clone()
        .ok_or("rollout missing")?;
    let revision = store.workload_revision(rollout.selection.revision)?;
    let candidate = bind(&mut store, &revision)?;
    store.advance_rollout(
        first.id,
        first.replicas[0].id,
        &rollout,
        UpdatePhase::Switching,
        Some(candidate.id),
    )?;
    let promoted = store.workload("web")?.replicas[0]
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
    let restored = store.workload("web")?;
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
        store.get(&candidate.id.to_string())?.desired,
        crate::domain::DesiredState::Stopped
    );
    assert_eq!(
        store.get(&instance.id.to_string())?.desired,
        crate::domain::DesiredState::Running
    );
    Ok(())
}

#[test]
fn concurrent_update_receipts_share_one_candidate_and_preserve_the_serving_launch()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let first_request = RequestId::new();
    let first = store.deploy_workload(first_request, spec()?)?;
    let original = store.workload_revision(first.revision)?;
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
    updated.command = vec!["new-command".into()];
    let request = RequestId::new();
    let accepted = store.deploy_workload(request, updated.clone())?;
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
        store.deploy_workload(RequestId::new(), updated.clone())?,
        accepted
    );
    assert_eq!(store.workload_revisions("web")?.len(), 2);
    let selection = desired(&accepted);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(store.deploy_workload(request, updated)?, accepted);
    assert_eq!(store.workload_selection(request)?, Some(selection));
    assert_eq!(
        store.workload_selection(first_request)?,
        Some(desired(&first))
    );
    Ok(())
}

#[test]
fn rollback_reuses_definition_but_allocates_a_new_launch_and_replay_cannot_roll_again()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let first = store.deploy_workload(RequestId::new(), spec()?)?;
    let original = store.workload_revision(first.revision)?;
    let old = bind(&mut store, &original)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound { instance: old.id },
    )?;
    let mut input = spec()?;
    input.command = vec!["updated".into()];
    let accepted = store.deploy_workload(RequestId::new(), input)?;
    let rollout = accepted.replicas[0].rollout.clone().ok_or("no rollout")?;
    let revision = store.workload_revision(rollout.selection.revision)?;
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
    assert_eq!(store.workload_revisions("web")?.len(), 2);
    assert!(store.workload_images()?.contains(&old.spec.image));
    assert!(matches!(
        store.request(
            old.id,
            RequestId::new(),
            crate::domain::OperationKind::Start
        ),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn removal_cancels_candidate_acquisition_before_a_paused_rollout_can_create_it()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let first = store.deploy_workload(RequestId::new(), spec()?)?;
    let original = store.workload_revision(first.revision)?;
    let old = bind(&mut store, &original)?;
    store.observe_replica(
        first.id,
        first.replicas[0].id,
        &State::Pending,
        State::Bound { instance: old.id },
    )?;
    let mut input = spec()?;
    input.command = vec!["updated".into()];
    let accepted = store.deploy_workload(RequestId::new(), input)?;
    let selection = accepted.replicas[0]
        .rollout
        .as_ref()
        .ok_or("rollout missing")?
        .selection
        .clone();
    let revision = store.workload_revision(selection.revision)?;
    store.begin_run(
        selection.run_request,
        revision.spec.run(revision.id),
        crate::domain::RunSource::Preparation {
            preparation: crate::domain::PreparationId::new(),
        },
    )?;
    let source = store.request_revision_source(revision.id)?;
    let state = crate::workload::AcquisitionState::Acquiring {
        source: crate::domain::RunSource::Preparation {
            preparation: crate::domain::PreparationId::new(),
        },
        stage: crate::domain::RunStage::Preparing,
    };
    store.observe_revision_source(&source, state.clone())?;
    assert_eq!(
        store.request_revision_source(revision.id)?.request_id,
        source.request_id
    );
    assert_eq!(store.revision_source(revision.id)?.state, state);
    store.remove_workload("web", RequestId::new())?;
    assert_eq!(
        store
            .run_intent(selection.run_request)?
            .ok_or("intent missing")?
            .state,
        crate::domain::RunState::Cancelled
    );
    assert!(store.pending_runs()?.is_empty());
    assert_eq!(
        store.get(&old.id.to_string())?.desired,
        crate::domain::DesiredState::Stopped
    );
    Ok(())
}

#[test]
fn publisher_ownership_and_memory_survive_deleting_until_removed()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let mut definition = spec()?;
    definition.publish.push("8080:80".parse()?);
    let request = RequestId::new();
    let workload = store.deploy_workload(request, definition.clone())?;
    let revision = store.workload_revision(workload.revision)?;
    assert_eq!(
        publisher(&store.connection, launch(&store, revision.id)?)?,
        Some(workload.id)
    );
    assert_eq!(publisher(&store.connection, RequestId::new())?, None);
    assert_eq!(
        store.publication_memory_mib()?,
        crate::publication::RESERVATION_MIB
    );
    let deleting = store.remove_workload("web", RequestId::new())?;
    assert_eq!(
        store.publication_memory_mib()?,
        crate::publication::RESERVATION_MIB
    );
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
            .workload_deployment(request, &definition)?
            .ok_or("deployment receipt missing")?
            .id,
        workload.id
    );
    Ok(())
}

#[test]
fn legacy_declarations_preserve_supervisor_owned_ports() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let workload = store.deploy_workload(RequestId::new(), spec()?)?;
    let revision = store.workload_revision(workload.revision)?;
    let mut record = serde_json::to_value(workload)?;
    record
        .as_object_mut()
        .ok_or("workload record must be an object")?
        .remove("managed_publications");
    store.connection.execute(
        "UPDATE workloads SET record=?1",
        [serde_json::to_string(&record)?],
    )?;
    assert!(!store.workload("web")?.managed_publications);
    assert_eq!(
        publisher(&store.connection, launch(&store, revision.id)?)?,
        None
    );
    assert_eq!(store.publication_memory_mib()?, 0);
    Ok(())
}

#[test]
fn equivalent_reapply_and_lost_response_survive_reopen_without_new_revision()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("controller.db");
    let id = RequestId::new();
    let mut store = ControllerStore::open(&path)?;
    let first = store.deploy_workload(id, spec()?)?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(first, store.deploy_workload(id, spec()?)?);
    assert_eq!(first, store.deploy_workload(RequestId::new(), spec()?)?);
    assert_eq!(store.workloads()?.len(), 1);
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
fn changed_input_and_action_conflicts_preserve_the_original_definition()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
    let id = RequestId::new();
    let first = store.deploy_workload(id, spec()?)?;
    let mut changed = spec()?;
    changed.source = crate::workload::Source::Image("other".into());
    assert!(matches!(
        store.deploy_workload(id, changed.clone()),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        store.remove_workload("web", id),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.workload("web")?, first);
    let updated = store.deploy_workload(RequestId::new(), changed)?;
    assert_ne!(updated.revision, first.revision);
    assert_eq!(store.workload_selection(id)?, Some(desired(&first)));
    assert!(matches!(updated.replicas[0].state, State::Retiring { .. }));
    Ok(())
}

#[test]
fn removal_retries_cannot_delete_a_later_workload_reusing_the_name()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
    let deploy = RequestId::new();
    let old = store.deploy_workload(deploy, spec()?)?;
    let removal = RequestId::new();
    let deleting = store.remove_workload("web", removal)?;
    store.observe_replica(
        old.id,
        old.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
    )?;
    store.finish_workload_removal(old.id)?;
    let new = store.deploy_workload(RequestId::new(), spec()?)?;
    assert_ne!(old.id, new.id);
    assert_eq!(store.remove_workload("web", removal)?.id, old.id);
    assert_eq!(store.deploy_workload(deploy, spec()?)?.id, old.id);
    assert_eq!(store.workload("web")?, new);
    Ok(())
}

#[test]
fn admission_limit_counts_live_declarations_and_does_not_bind_rejected_requests()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
    for index in 0..crate::workload::MAX_WORKLOADS {
        let mut input = spec()?;
        input.name = format!("service-{index}");
        store.deploy_workload(RequestId::new(), input)?;
    }
    let request = RequestId::new();
    assert!(matches!(
        store.deploy_workload(request, spec()?),
        Err(StoreError::Busy(_))
    ));
    let deleting = store.remove_workload("service-0", RequestId::new())?;
    assert!(matches!(
        store.deploy_workload(request, spec()?),
        Err(StoreError::Busy(_))
    ));
    store.observe_replica(
        deleting.id,
        deleting.replicas[0].id,
        &deleting.replicas[0].state,
        State::Removed,
    )?;
    store.finish_workload_removal(deleting.id)?;
    let accepted = store.deploy_workload(request, spec()?)?;
    assert_eq!(store.workloads()?.len(), crate::workload::MAX_WORKLOADS);
    assert_eq!(store.deploy_workload(request, spec()?)?, accepted);
    Ok(())
}

#[test]
fn removal_cancels_pending_acquisition_in_the_same_commit_before_reconciliation()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let workload = store.deploy_workload(RequestId::new(), spec()?)?;
    let revision = store.workload_revision(workload.revision)?;
    store.begin_run(
        launch(&store, revision.id)?,
        revision.spec.run(revision.id),
        crate::domain::RunSource::Preparation {
            preparation: crate::domain::PreparationId::new(),
        },
    )?;
    store.remove_workload("web", RequestId::new())?;
    drop(store);
    let store = ControllerStore::open(&path)?;
    let intent = store
        .run_intent(launch(&store, revision.id)?)?
        .ok_or("pending child disappeared")?;
    assert_eq!(intent.state, crate::domain::RunState::Cancelled);
    assert!(store.pending_runs()?.is_empty());
    Ok(())
}
