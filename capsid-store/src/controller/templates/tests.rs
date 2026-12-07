use capsid_authority::Authority;
use capsid_host::StateLayout;
use capsid_model::{InstanceSpec, Name, OperationKind, RunSpec, Valid, time::UnixMillis};

use crate::{
    NewInstance,
    controller::templates::*,
    scope::Scope,
    testing::{
        self, Result,
        templates::{capture, job_source, ready, stopped},
        valid_name,
    },
};

#[test]
fn test_capture_receipt_survives_restart_and_blocks_source_mutations() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let (request, record) = capture(&mut store)?;
    assert!(
        store
            .request_operation(record.instance, RequestId::new(), OperationKind::Start)
            .is_err()
    );
    assert!(
        store
            .request_operation(record.instance, RequestId::new(), OperationKind::Remove)
            .is_err()
    );
    assert!(!serde_json::to_string(&record)?.contains("not-copied"));
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.create_template(&request, 1)?.id, record.id);
    let wrong = CreateRequest {
        name: Some("other".into()),
        ..request
    };
    assert!(store.create_template(&wrong, 1).is_err());
    let ready = ready(&mut store, &record)?;
    assert_eq!(store.find_template("python")?, ready);
    assert!(!store.template_busy(record.instance)?);
    Ok(())
}

#[test]
fn test_deletion_preserves_accepted_consumer_and_rejects_new_consumers() -> Result {
    let mut store = testing::store()?;
    let (_, record) = capture(&mut store)?;
    let record = ready(&mut store, &record)?;
    let mut run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"clone","template":"python","argv":[],"entrypoint":null,
        "working_directory":null,"user":null,"stop_signal":null,
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let mut spec = store.find_instance("source")?.spec;
    spec.name = valid_name("clone");
    spec.environment.clear();
    let source = RunSource::Template {
        template: record.id,
        manifest: capsid_protocol::ContentDigest::read(b"manifest".as_slice())?,
        spec: Box::new(spec),
    };
    let request = RequestId::new();
    store.begin_run(request, run.clone(), source.clone())?;
    let remove = RequestId::new();
    store.remove_template("python", remove)?;
    assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
    assert_eq!(
        store
            .begin_run(request, run.clone(), source.clone())?
            .request_id,
        request
    );
    run.name = valid_name("second");
    assert!(store.begin_run(RequestId::new(), run, source).is_err());
    store.cancel_run(request)?;
    assert!(store.inspect_template("python")?.consumers.is_empty());
    assert_eq!(store.remove_template("python", remove)?.id, record.id);
    Ok(())
}

#[test]
fn test_deleted_name_reuse_cannot_redirect_capture_or_deletion_receipts() -> Result {
    let mut store = testing::store()?;
    let (request, original) = capture(&mut store)?;
    let remove = RequestId::new();
    let deleting = store.remove_template("python", remove)?;
    let mut deleted = deleting.clone();
    deleted.state = State::Deleted;
    store.observe_template(&deleting, &deleted)?;
    let next_request = CreateRequest {
        request_id: RequestId::new(),
        ..request.clone()
    };
    let next = store.create_template(&next_request, 128 * 1024 * 1024)?;
    assert_ne!(next.id, original.id);
    assert_eq!(store.create_template(&request, 1)?.id, original.id);
    assert_eq!(store.remove_template("python", remove)?.id, original.id);
    assert_eq!(store.find_template("python")?.id, next.id);
    assert!(store.remove_template("python", request.request_id).is_err());
    Ok(())
}

#[test]
fn test_template_storage_budget_keeps_failed_reservation_out_of_catalogue() -> Result {
    let mut store = testing::store()?;
    stopped(&mut store)?;
    let request = CreateRequest {
        request_id: RequestId::new(),
        instance: "source".into(),
        name: Some("full".into()),
    };
    assert!(matches!(
        store.create_template(&request, STORAGE_BUDGET + 1),
        Err(StoreError::QuotaExceeded(_))
    ));
    assert!(store.list_templates()?.is_empty());
    let record = store.create_template(&request, STORAGE_BUDGET)?;
    ready(&mut store, &record)?;
    let next = CreateRequest {
        request_id: RequestId::new(),
        name: Some("extra".into()),
        ..request
    };
    assert!(matches!(
        store.create_template(&next, 1),
        Err(StoreError::QuotaExceeded(_))
    ));
    assert_eq!(
        store.inspect_template("full")?.catalogue_reserved_bytes,
        STORAGE_BUDGET
    );
    assert_eq!(store.list_templates()?.len(), 1);
    Ok(())
}

#[test]
fn test_created_and_stopped_clones_pin_template_until_instance_removal() -> Result {
    let mut store = testing::store()?;
    let (_, record) = capture(&mut store)?;
    ready(&mut store, &record)?;
    let mut spec = store.find_instance("source")?.spec;
    spec.name = valid_name("clone");
    let run: RunSpec = serde_json::from_value(serde_json::json!({
        "name":"clone", "template":"python",
        "resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}
    }))?;
    let manifest = capsid_protocol::ContentDigest::read(b"manifest".as_slice())?;
    let request = RequestId::new();
    store.begin_run(
        request,
        run.clone(),
        RunSource::Template {
            template: record.id,
            manifest: manifest.clone(),
            spec: Box::new(spec.clone()),
        },
    )?;
    let clone = store
        .create_instance(
            NewInstance::new(request, spec).run(capsid_model::NamedCreation { run, manifest }),
        )?
        .instance;
    store.request_operation(clone.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        clone.id,
        clone.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.remove_template("python", RequestId::new())?;
    assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
    store.request_operation(clone.id, RequestId::new(), OperationKind::Remove)?;
    assert_eq!(store.inspect_template("python")?.consumers, vec![request]);
    store.observe_instance(clone.id, clone.attempt, ObservedState::Removed)?;
    assert!(store.inspect_template("python")?.consumers.is_empty());
    Ok(())
}

#[test]
fn test_service_revisions_pin_templates_through_scaling_rollback_and_removal() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let (_, record) = capture(&mut store)?;
    let record = ready(&mut store, &record)?;
    let (mut definition, selection) = job_source(&store, &record, "workers")?;
    definition.template.kind = capsid_model::workload::Kind::Service;
    let accepted = RequestId::new();
    let first = store.deploy_workload_with_source(
        accepted,
        Valid::create(definition.clone())?,
        Some(selection),
        None,
        UnixMillis::now(),
    )?;
    let pinned = store.find_revision_source(first.revision)?;
    store.remove_template("python", RequestId::new())?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_revision_source(first.revision)?, pinned);
    assert_eq!(
        store.deploy_workload(
            accepted,
            Valid::create(definition.clone())?,
            UnixMillis::now()
        )?,
        first
    );
    let (mut rejected, selection) = job_source(&store, &record, "new-service")?;
    rejected.template.kind = capsid_model::workload::Kind::Service;
    assert!(matches!(
        store.deploy_workload_with_source(
            RequestId::new(),
            Valid::create(rejected)?,
            Some(selection),
            None,
            UnixMillis::now(),
        ),
        Err(StoreError::Conflict(_))
    ));

    let second = store.create_template(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "source".into(),
            name: Some("python-v2".into()),
        },
        128 * 1024 * 1024,
    )?;
    let second = ready(&mut store, &second)?;
    let (_, selection) = job_source(&store, &second, "workers")?;
    definition.template.launch.source = capsid_model::Source::Template("python-v2".into());
    let updated = store.deploy_workload_with_source(
        RequestId::new(),
        Valid::create(definition)?,
        Some(selection),
        None,
        UnixMillis::now(),
    )?;
    assert_ne!(updated.revision, first.revision);
    let owners = store.inspect_template("python")?;
    assert_eq!(owners.workload_consumers, vec![first.id]);
    assert_eq!(owners.revision_consumers.len(), 1);
    assert_eq!(owners.revision_consumers[0].revision, first.revision);
    assert!(owners.revision_consumers[0].instances.is_empty());

    store.scale_workload("workers", RequestId::new(), 2, UnixMillis::now())?;
    let rollback = RequestId::new();
    let restored =
        store.rollback_workload("workers", rollback, first.revision, UnixMillis::now())?;
    assert_eq!(restored.desired_replicas, 2);
    assert_eq!(store.find_revision_source(restored.revision)?, pinned);
    assert_eq!(
        store.rollback_workload("workers", rollback, first.revision, UnixMillis::now())?,
        restored
    );
    assert_eq!(
        store.inspect_template("python-v2")?.revision_consumers[0].revision,
        updated.revision
    );

    let deleting = store.remove_workload(
        "workers",
        RequestId::new(),
        UnixMillis::now(),
        &testing::boot(),
    )?;
    for replica in deleting.replicas {
        store.observe_replica(
            deleting.id,
            replica.id,
            &replica.state,
            capsid_model::workload::State::Removed,
            UnixMillis::now(),
        )?;
    }
    store.finish_workload_removal(first.id, UnixMillis::now())?;
    assert!(
        store
            .inspect_template("python")?
            .revision_consumers
            .is_empty()
    );
    assert!(
        store
            .inspect_template("python-v2")?
            .revision_consumers
            .is_empty()
    );
    Ok(())
}

#[test]
fn test_queued_template_jobs_pin_before_group_admission_and_survive_reopen() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let (_, record) = capture(&mut store)?;
    let record = ready(&mut store, &record)?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(capsid_model::job::group::Spec {
            name: valid_name("batch"),
            concurrency: 1.try_into()?,
        })?,
    )?;
    let request = RequestId::new();
    let (definition, source) = job_source(&store, &record, "first")?;
    let first = store.submit_group_job_with_source(
        group.id.to_string(),
        request,
        Valid::create(definition.clone())?,
        Some(source),
        UnixMillis::now(),
    )?;
    assert!(!store.group_launch_admitted(first.id)?);
    assert!(
        store
            .get_creation(first.job_replica().ok_or("missing replica")?.run_request)?
            .is_none()
    );
    assert_eq!(
        store.inspect_template("python")?.workload_consumers,
        vec![first.id]
    );
    let accepted = store.find_revision_source(first.revision)?;
    assert!(
        matches!(accepted.state,AcquisitionState::Ready { template:Some(id),.. } if id==record.id)
    );
    let deleting = store.remove_template("python", RequestId::new())?;
    drop(store);
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(store.find_revision_source(first.revision)?, accepted);
    assert_eq!(
        store.inspect_template("python")?.workload_consumers,
        vec![first.id]
    );
    assert_eq!(
        store
            .submit_group_job_with_source(
                group.id.to_string(),
                request,
                Valid::create(definition)?,
                None,
                UnixMillis::now(),
            )?
            .id,
        first.id
    );
    let (definition, source) = job_source(&store, &record, "rejected")?;
    assert!(matches!(
        store.submit_group_job_with_source(
            group.id.to_string(),
            RequestId::new(),
            Valid::create(definition)?,
            Some(source),
            UnixMillis::now(),
        ),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(store.list_workloads()?.len(), 1);
    assert_eq!(store.find_template(record.id)?, deleting);
    Ok(())
}

#[test]
fn test_job_template_reference_survives_stopping_and_releases_after_removal() -> Result {
    let mut store = testing::store()?;
    let (_, record) = capture(&mut store)?;
    let record = ready(&mut store, &record)?;
    let request = RequestId::new();
    let (definition, selection) = job_source(&store, &record, "task")?;
    let workload = store.deploy_workload_with_source(
        request,
        Valid::create(definition)?,
        Some(selection),
        None,
        UnixMillis::now(),
    )?;
    let revision = store.find_workload_revision(workload.revision)?;
    let source = store.find_revision_source(revision.id)?;
    let AcquisitionState::Ready {
        manifest,
        mut resolved,
        ..
    } = source.state
    else {
        return Err("source is not ready".into());
    };
    let request = workload.job_replica().ok_or("missing replica")?.run_request;
    let mut run = revision.spec.run(revision.id);
    run.name = Name::workload_run(request.as_uuid());
    resolved.name = run.name.clone();
    store.remove_template("python", RequestId::new())?;
    let instance = store
        .create_instance(
            NewInstance::new(request, *resolved).run(capsid_model::NamedCreation { run, manifest }),
        )?
        .instance;
    assert_eq!(
        store.get_template_launch_source(instance.id)?,
        Some(record.id)
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert_eq!(
        store.inspect_template("python")?.workload_consumers,
        vec![workload.id]
    );
    let deleting = store.remove_workload(
        workload.id.to_string(),
        RequestId::new(),
        UnixMillis::now(),
        &testing::boot(),
    )?;
    let replica = deleting.job_replica().ok_or("missing replica")?;
    store.observe_replica(
        deleting.id,
        replica.id,
        &replica.state,
        capsid_model::workload::State::Removed,
        UnixMillis::now(),
    )?;
    store.finish_workload_removal(deleting.id, UnixMillis::now())?;
    // A declaration tombstone cannot hide a retained execution's disk ownership.
    assert_eq!(
        store.inspect_template("python")?.workload_consumers,
        vec![workload.id]
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    assert!(
        store
            .inspect_template("python")?
            .workload_consumers
            .is_empty()
    );
    Ok(())
}

#[test]
fn test_capture_rejects_a_source_that_can_restart_or_has_external_state() -> Result {
    let mut store = testing::store()?;
    let instance = stopped(&mut store)?;
    let baseline = serde_json::to_value(&instance.spec)?;
    for (key, value) in [
        ("auto_remove", serde_json::json!(true)),
        ("restart", serde_json::json!("unless_stopped")),
        (
            "secrets",
            serde_json::json!({"environment": {"TOKEN": "api-token"}}),
        ),
    ] {
        let mut input = baseline.clone();
        input[key] = value;
        let spec: InstanceSpec = serde_json::from_value(input)?;
        assert!(
            validate_source(&spec).is_err(),
            "accepted source policy {key}"
        );
    }
    assert!(validate_source(&instance.spec).is_ok());
    Ok(())
}

fn project(store: &mut ControllerStore, path: &str) -> Result<ProjectId> {
    let request = capsid_model::project::CreateRequest {
        request_id: RequestId::new(),
        path: path.into(),
        kind: None,
        profile: None,
        labels: Default::default(),
    };
    Ok(store.create_project(&request, UnixMillis::from_ms(1))?.id)
}

#[test]
fn test_a_shared_template_is_found_below_its_project_or_from_every_project() -> Result {
    let mut store = testing::store()?;
    let (_, record) = capture(&mut store)?;
    let team = project(&mut store, "team-a")?;
    let below = project(&mut store, "default/tools")?;
    let found = |store: &mut ControllerStore, project| {
        store.set_scope(Scope::Project(project));
        let found = store.find_template("python").map(|template| template.id);
        store.set_scope(Scope::All);
        found
    };
    assert!(found(&mut store, team).is_err());
    assert!(found(&mut store, below).is_err());
    store.set_scope(Scope::Project(team));
    assert!(store.find_template(record.id).is_err());
    store.set_scope(Scope::All);

    assert_eq!(
        store.share_template("python", Share::Subtree)?.share,
        Share::Subtree
    );
    assert_eq!(found(&mut store, below)?, record.id);
    assert!(found(&mut store, team).is_err());
    store.share_template("python", Share::Cluster)?;
    assert_eq!(found(&mut store, team)?, record.id);
    store.set_scope(Scope::Project(team));
    assert_eq!(
        store.inspect_template("python")?.record.share,
        Share::Cluster
    );
    store.set_scope(Scope::All);
    store.share_template("python", Share::Private)?;
    assert!(found(&mut store, team).is_err());
    assert!(found(&mut store, below).is_err());
    Ok(())
}

#[test]
fn test_a_captured_template_counts_its_private_disk_toward_snapshots() -> Result {
    let mut store = testing::store()?;
    let (_, record) = capture(&mut store)?;
    let project = ProjectId::DEFAULT;
    assert_eq!(store.project_usage(project)?.snapshot_mib, 128);
    ready(&mut store, &record)?;
    assert_eq!(store.project_usage(project)?.snapshot_mib, 32);
    Ok(())
}

#[test]
fn test_a_top_level_project_holds_a_share_of_template_storage_unless_its_profile_sizes_snapshots()
-> Result {
    let share = STORAGE_BUDGET.div_ceil(DEFAULT_SHARE);
    for (name, limits, refused) in [
        ("team-a", vec![], true),
        ("team-b", vec![(Limit::SnapshotMib, Some(4096))], false),
    ] {
        let mut store = testing::store()?;
        let team = testing::limited_project(&mut store, name, limits)?;
        store.set_scope(Scope::Project(team.id));
        stopped(&mut store)?;
        let request = |name: &str| CreateRequest {
            request_id: RequestId::new(),
            instance: "source".into(),
            name: Some(name.into()),
        };
        let first = store.create_template(&request("first"), share)?;
        ready(&mut store, &first)?;
        let second = store.create_template(&request("second"), 1);
        assert_eq!(
            matches!(second, Err(StoreError::QuotaExceeded(_))),
            refused,
            "{name}: {second:?}"
        );
    }
    Ok(())
}
