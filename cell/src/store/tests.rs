use super::*;

#[test]
fn volume_location_binds_replays_and_partitions_provisioning_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let node = crate::domain::NodeId::new();
    let request = RequestId::new();
    let spec = VolumeSpec {
        filesystem: crate::volume::Filesystem::Ext4,
        name: "remote".into(),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let first = store.create_volume_on(request, spec.clone(), Some(node))?;
    for index in 0..crate::volume::MAX_PROVISIONING_JOBS {
        store.create_volume(
            RequestId::new(),
            VolumeSpec {
                name: format!("local-{index}"),
                ..spec.clone()
            },
        )?;
    }
    assert!(matches!(
        store.create_volume(
            RequestId::new(),
            VolumeSpec {
                name: "excess".into(),
                ..spec.clone()
            }
        ),
        Err(StoreError::Busy(_))
    ));
    store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            name: "remote-two".into(),
            ..spec.clone()
        },
        Some(node),
    )?;
    assert!(matches!(
        store.create_volume_on(
            RequestId::new(),
            VolumeSpec {
                name: "remote-excess".into(),
                ..spec.clone()
            },
            Some(node)
        ),
        Err(StoreError::Busy(_))
    ));
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store
            .create_volume_on(request, spec.clone(), Some(node))?
            .id,
        first.id
    );
    for changed in [None, Some(crate::domain::NodeId::new())] {
        assert!(matches!(
            store.create_volume_on(request, spec.clone(), changed),
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            store.volume_creation(request, &spec, changed),
            Err(StoreError::Conflict(_))
        ));
    }
    assert_eq!(store.volume(&first.id.to_string())?.worker, Some(node));
    Ok(())
}

#[test]
fn mounted_volume_location_must_match_execution_target() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let node = crate::domain::NodeId::new();
    let volume = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            filesystem: crate::volume::Filesystem::Ext4,
            name: "data".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(node),
    )?;
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let mounts = [Mount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    validate_mounts(&store.connection, &mounts, Some(node))?;
    for wrong in [None, Some(crate::domain::NodeId::new())] {
        assert!(matches!(
            validate_mounts(&store.connection, &mounts, wrong),
            Err(StoreError::Conflict(_))
        ));
    }
    let local = store.create_volume(
        RequestId::new(),
        VolumeSpec {
            filesystem: crate::volume::Filesystem::Ext4,
            name: "local".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
    )?;
    let serialized = serde_json::to_value(&local)?;
    assert!(serialized.get("worker").is_none());
    assert_eq!(serde_json::from_value::<Volume>(serialized)?.worker, None);
    Ok(())
}

#[test]
fn upload_bindings_survive_removal_and_reopen_and_keep_existing_receipts_at_capacity()
-> Result<(), Box<dyn std::error::Error>> {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let original = store.create(RequestId::new(), spec("copy"))?.instance;
    let action = cell_protocol::copy::Action::Upload {
        path: b"/data".to_vec(),
        identity: "a".repeat(64),
    };
    let first = RequestId::new();
    store.bind_copy(first, original.id, &action)?;
    for _ in 1..cell_protocol::copy::MAX_HISTORY {
        store.bind_copy(RequestId::new(), original.id, &action)?;
    }
    assert!(
        store
            .bind_copy(RequestId::new(), original.id, &action)
            .is_err()
    );
    store.bind_copy(first, original.id, &action)?;
    let changed = cell_protocol::copy::Action::Upload {
        path: b"/another".to_vec(),
        identity: "a".repeat(64),
    };
    assert!(store.bind_copy(first, original.id, &changed).is_err());
    store.observe(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request(original.id, RequestId::new(), OperationKind::Remove)?;
    store.observe(original.id, original.attempt, ObservedState::Removed)?;
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
    let replacement = reopened.create(RequestId::new(), spec("copy"))?.instance;
    assert_ne!(replacement.id, original.id);
    assert!(reopened.bind_copy(first, replacement.id, &action).is_err());
    reopened.bind_copy(first, original.id, &action)?;
    reopened.bind_copy(RequestId::new(), replacement.id, &action)?;
    assert!(open_version(&path, 5).is_err());
    Ok(())
}
use crate::domain::ResourceLimits;

#[test]
fn known_exit_cannot_be_replaced_by_a_weaker_or_conflicting_observation()
-> Result<(), Box<dyn std::error::Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let instance = store.create(RequestId::new(), spec("known-exit"))?.instance;
    let known = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(19)),
    };
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.observe(instance.id, instance.attempt, known.clone())?);
    assert!(!store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None }
    )?);
    assert!(!store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0))
        }
    )?);
    assert_eq!(store.get(&instance.id.to_string())?.observed, known);
    Ok(())
}

#[test]
fn known_startup_failure_keeps_its_diagnostic_during_termination_recovery()
-> Result<(), Box<dyn std::error::Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let instance = store
        .create(RequestId::new(), spec("known-failure"))?
        .instance;
    let known = ObservedState::Failed {
        code: None,
        stage: StartupStage::Application,
        reason: "executable missing".into(),
    };
    store.observe(instance.id, instance.attempt, known.clone())?;
    assert!(!store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None }
    )?);
    assert_eq!(store.get(&instance.id.to_string())?.observed, known);
    Ok(())
}

#[test]
fn automatic_completion_survives_reopen_and_name_reuse_without_reexecuting()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let mut input = spec("ephemeral");
    input.auto_remove = true;
    let created = store.create(request, input.clone())?;
    let id = created.instance.id;
    let attempt = created.instance.attempt;
    let observed = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(23)),
    };
    store.observe(id, attempt, observed.clone())?;
    let mut app = crate::logs::RetainedLog::default();
    app.append(9, b"once\n")?;
    let mut serial = crate::logs::RetainedLog::default();
    serial.append(0, b"boot\n")?;
    assert!(store.begin_auto_remove(id, attempt, &app, &serial)?);
    let pending = store.get(&id.to_string())?;
    assert_eq!(pending.desired, DesiredState::Absent);
    assert_eq!(pending.observed, ObservedState::Deleting);
    assert_eq!(
        store.operation(pending.operation)?.action,
        OperationKind::Remove
    );
    assert!(!store.begin_auto_remove(id, attempt, &Default::default(), &Default::default())?);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store.completion_log(id, false)?.ok_or("missing log")?.bytes,
        b"once\n"
    );
    assert_eq!(
        store
            .completion_log(id, true)?
            .ok_or("missing serial")?
            .bytes,
        b"boot\n"
    );
    store.observe(id, attempt, ObservedState::Removed)?;
    let replacement = store.create(RequestId::new(), spec("ephemeral"))?.instance;
    assert_ne!(replacement.id, id);
    assert_eq!(store.create(request, input.clone())?.instance.id, id);
    assert_eq!(store.attempt(&id.to_string(), attempt)?.observed, observed);
    assert_eq!(
        store.operation(created.operation.id)?.state,
        OperationState::Complete
    );
    input.auto_remove = false;
    assert!(store.create(request, input).is_err());
    Ok(())
}

#[test]
fn receipt_and_removal_intent_roll_back_together_when_the_transaction_fails()
-> Result<(), Box<dyn std::error::Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut input = spec("atomic");
    input.auto_remove = true;
    let instance = store.create(RequestId::new(), input)?.instance;
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.connection.execute_batch("CREATE TRIGGER deny_remove BEFORE INSERT ON operations WHEN json_extract(NEW.record,'$.action')='remove' BEGIN SELECT RAISE(ABORT,'injected removal failure'); END;")?;
    assert!(
        store
            .begin_auto_remove(
                instance.id,
                instance.attempt,
                &Default::default(),
                &Default::default()
            )
            .is_err()
    );
    let retained = store.get(&instance.id.to_string())?;
    assert!(retained.completion.is_none());
    assert_eq!(retained.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .connection
            .query_row("SELECT COUNT(*) FROM completion_logs", [], |row| row
                .get::<_, i64>(0))?,
        0
    );
    store.connection.execute_batch("DROP TRIGGER deny_remove")?;
    assert!(store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default()
    )?);
    Ok(())
}

#[test]
fn unknown_or_active_attempts_cannot_complete_and_auto_remove_policy_forbids_start()
-> Result<(), Box<dyn std::error::Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut input = spec("unknown");
    input.auto_remove = true;
    let instance = store.create(RequestId::new(), input)?.instance;
    assert!(!store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default()
    )?);
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Unknown {
            reason: "lost VMM".into(),
        },
    )?;
    assert!(!store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default()
    )?);
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(
        store
            .request(instance.id, RequestId::new(), OperationKind::Start)
            .is_err()
    );
    assert!(!store.begin_auto_remove(
        instance.id,
        AttemptId::new(),
        &Default::default(),
        &Default::default()
    )?);
    let bad = crate::logs::RetainedLog {
        start: 0,
        end: 10,
        bytes: vec![1],
    };
    assert!(
        store
            .begin_auto_remove(instance.id, instance.attempt, &bad, &Default::default())
            .is_err()
    );
    assert!(store.get(&instance.id.to_string())?.completion.is_none());
    Ok(())
}

#[test]
fn bounded_completion_eviction_preserves_offsets_and_actual_outcomes()
-> Result<(), Box<dyn std::error::Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut first = None;
    let mut app = crate::logs::RetainedLog::default();
    app.append(0, &vec![240; crate::logs::LOG_CAPACITY + 4])?;
    for index in 0..=crate::logs::COMPLETION_RETENTION {
        let mut input = spec(&format!("bounded-{index}"));
        input.auto_remove = true;
        let instance = store.create(RequestId::new(), input)?.instance;
        if first.is_none() {
            first = Some(instance.id);
        }
        store.observe(
            instance.id,
            instance.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(37)),
            },
        )?;
        assert!(store.begin_auto_remove(instance.id, instance.attempt, &app, &app)?);
        store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
    }
    let (rows, bytes): (i64, i64) = store.connection.query_row(
        "SELECT COUNT(*), SUM(length(application)+length(serial)) FROM completion_logs",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(rows, crate::logs::COMPLETION_RETENTION as i64);
    assert_eq!(
        bytes,
        (2 * crate::logs::LOG_CAPACITY * crate::logs::COMPLETION_RETENTION) as i64
    );
    let id = first.ok_or("missing first result")?;
    let evicted = store
        .completion_log(id, false)?
        .ok_or("missing completion")?;
    assert!(evicted.bytes.is_empty());
    assert_eq!(evicted.end, (crate::logs::LOG_CAPACITY + 4) as u64);
    assert!(matches!(
        evicted.chunk(0),
        cell_protocol::GuestResult::Logs {
            truncated: true,
            ..
        }
    ));
    assert!(matches!(
        store.attempts(&id.to_string())?[0].observed,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(37))
        }
    ));
    Ok(())
}

fn spec(name: &str) -> InstanceSpec {
    InstanceSpec {
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: name.to_owned(),
        image: "image".to_owned(),
        argv: vec!["/app/hello".to_owned()],
        env: Default::default(),
        process: Default::default(),
        resources: ResourceLimits::default(),
    }
}

fn named(name: &str) -> Result<NamedCreation, Box<dyn std::error::Error>> {
    Ok(NamedCreation {
        run: RunSpec {
            template: None,
            workspaces: Vec::new(),
            private_network: None,
            secret_environment: Default::default(),
            readiness: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            name: name.to_owned(),
            image: "local-name".to_owned(),
            pull_policy: Default::default(),
            argv: Vec::new(),
            entrypoint: None,
            environment: Default::default(),
            working_directory: None,
            user: None,
            stop_signal: None,
            resources: ResourceLimits::default(),
        },
        manifest: cell_image::ContentDigest::read(b"original manifest".as_slice())?,
    })
}

#[test]
fn named_creation_pins_resolution_and_input_after_reopen_and_removal()
-> Result<(), Box<dyn std::error::Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let input = named("original")?;
    let original = store.create_run(request, input.clone(), spec("original"))?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
    let retry = reopened
        .creation_for_run(request, &input.run)?
        .ok_or("missing creation")?;
    assert_eq!(retry.instance.id, original.instance.id);
    assert_eq!(retry.instance.attempt, original.instance.attempt);
    assert_eq!(retry.operation.id, original.operation.id);
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert_eq!(retry.instance.creation_input.as_ref(), Some(&input));
    // The transactional recheck must also ignore a newly resolved image.
    let mut changed_resolution = spec("original");
    changed_resolution.image = "a different prepared image".to_owned();
    let mut changed_selection = input.clone();
    changed_selection.manifest = cell_image::ContentDigest::read(b"new manifest".as_slice())?;
    let retried = reopened.create_run(request, changed_selection, changed_resolution)?;
    assert_eq!(retried.instance.spec, original.instance.spec);
    assert_eq!(retried.instance.creation_input.as_ref(), Some(&input));
    let mut different = input.run.clone();
    different.user = Some("0".to_owned());
    assert!(matches!(
        reopened.creation_for_run(request, &different),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        reopened.creation_for_request(request, &original.instance.spec),
        Err(StoreError::Conflict(_))
    ));
    assert!(reopened.list()?.is_empty());
    Ok(())
}

#[test]
fn concurrent_named_requests_keep_the_winning_resolution() -> Result<(), Box<dyn std::error::Error>>
{
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("controller.db");
    let mut left = ControllerStore::open(&path)?;
    let mut right = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let first_input = named("race")?;
    let mut second_input = first_input.clone();
    second_input.manifest = cell_image::ContentDigest::read(b"later selection".as_slice())?;
    let mut second_spec = spec("race");
    second_spec.image = "later image".to_owned();
    let barrier = std::sync::Barrier::new(2);
    let (first, second) = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            barrier.wait();
            left.create_run(request, first_input, spec("race"))
        });
        let b = scope.spawn(|| {
            barrier.wait();
            right.create_run(request, second_input, second_spec)
        });
        (a.join(), b.join())
    });
    let first = first.map_err(|_| "first writer panicked")??;
    let second = second.map_err(|_| "second writer panicked")??;
    assert_eq!(first.instance.id, second.instance.id);
    assert_eq!(first.instance.spec, second.instance.spec);
    assert_eq!(
        first.instance.creation_input,
        second.instance.creation_input
    );
    assert_eq!(first.operation.id, second.operation.id);
    assert_eq!(left.list()?.len(), 1);
    Ok(())
}

#[test]
fn creation_retry_survives_database_reopen_without_allocating_another_attempt()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("controller.db");
    let request = RequestId::new();
    let first = ControllerStore::open(&path)?.create(request, spec("hello"))?;
    // A pre-feature record has no original named input to reconstruct.
    let legacy = Connection::open(&path)?;
    legacy.execute(
        "UPDATE instances SET record=json_remove(record,'$.creation_input')",
        [],
    )?;
    legacy.pragma_update(None, "user_version", 1)?;
    legacy.execute_batch("DROP TABLE controller_authority_cursor")?;
    drop(legacy);
    std::fs::remove_file(authority::journal_path(&path))?;
    let mut reopened = ControllerStore::open(&path)?;
    assert_eq!(
        reopened
            .connection
            .pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))?,
        CONTROLLER_SCHEMA_VERSION
    );
    assert!(matches!(open(&path), Err(StoreError::Conflict(_))));
    let retry = reopened.create(request, spec("hello"))?;
    assert_eq!(
        (
            first.instance.id,
            first.instance.attempt,
            first.operation.id
        ),
        (
            retry.instance.id,
            retry.instance.attempt,
            retry.operation.id
        )
    );
    assert_eq!(reopened.list()?.len(), 1);
    assert!(retry.instance.creation_input.is_none());
    assert!(matches!(
        reopened.creation_for_run(request, &named("hello")?.run),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        reopened.create(request, spec("other")),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn volume_requests_retain_identity_through_capacity_limits_deletion_and_name_reuse()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let spec = VolumeSpec {
        filesystem: crate::volume::Filesystem::Ext4,
        name: "data".into(),
        size_mib: 32,
        uid: 1001,
        gid: 1002,
    };
    let request = RequestId::new();
    let first = store.create_volume(request, spec.clone())?;
    assert_eq!(store.create_volume(request, spec.clone())?.id, first.id);
    let mut changed = spec.clone();
    changed.uid = 0;
    assert!(store.create_volume(request, changed).is_err());
    assert!(store.create_volume(RequestId::new(), spec.clone()).is_err());
    let second = store.create_volume(
        RequestId::new(),
        VolumeSpec {
            name: "second".into(),
            ..spec.clone()
        },
    )?;
    assert!(matches!(
        store.create_volume(
            RequestId::new(),
            VolumeSpec {
                name: "third".into(),
                ..spec.clone()
            }
        ),
        Err(StoreError::Busy(_))
    ));
    store.observe_volume(first.id, VolumeState::Ready)?;
    store.observe_volume(second.id, VolumeState::Ready)?;
    let removed_request = RequestId::new();
    assert_eq!(
        store.remove_volume("data", removed_request)?.state,
        VolumeState::Deleting
    );
    assert!(!store.observe_volume(first.id, VolumeState::Ready)?);
    store.observe_volume(first.id, VolumeState::Removed)?;
    assert!(matches!(
        store.volume("data"),
        Err(StoreError::VolumeNotFound(_))
    ));
    assert_eq!(store.remove_volume("data", removed_request)?.id, first.id);
    assert_eq!(
        store
            .remove_volume(&first.id.to_string(), removed_request)?
            .id,
        first.id
    );
    assert!(matches!(
        store.remove_volume("different", removed_request),
        Err(StoreError::Conflict(_))
    ));
    let replacement = store.create_volume(RequestId::new(), spec.clone())?;
    assert_ne!(replacement.id, first.id);
    assert_eq!(
        store.create_volume(request, spec)?.state,
        VolumeState::Removed
    );
    assert_eq!(store.remove_volume("data", removed_request)?.id, first.id);
    assert_eq!(store.volume("data")?.id, replacement.id);
    assert_eq!(store.volume("data")?.state, VolumeState::Creating);
    Ok(())
}

#[test]
fn pending_runs_pin_volume_ids_and_stopped_instances_keep_deletion_references()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let allocation = VolumeSpec {
        filesystem: crate::volume::Filesystem::Ext4,
        name: "data".into(),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume(RequestId::new(), allocation.clone())?;
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let mut input = named("pending")?.run;
    input.mounts = vec![MountRequest {
        volume: "data".into(),
        target: "/data".into(),
        read_only: false,
    }];
    let request = RequestId::new();
    let source = RunSource::Preparation {
        preparation: crate::domain::PreparationId::new(),
    };
    let intent = store.begin_run(request, input.clone(), source.clone())?;
    assert_eq!(intent.mounts[0].volume, volume.id);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert!(store.remove_volume("data", RequestId::new()).is_err());
    store.cancel_run(request)?;
    let mut selected = spec("retained");
    selected.mounts = intent.mounts.clone();
    let instance = store.create(RequestId::new(), selected)?.instance;
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.remove_volume("data", RequestId::new()).is_err());
    let aliased = vec![
        input.mounts[0].clone(),
        MountRequest {
            volume: volume.id.to_string(),
            target: "/other".into(),
            read_only: true,
        },
    ];
    assert!(store.resolve_mounts(&aliased).is_err());
    store.request(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe(instance.id, instance.attempt, ObservedState::Removed)?;
    store.remove_volume("data", RequestId::new())?;
    store.observe_volume(volume.id, VolumeState::Removed)?;
    let replacement = store.create_volume(RequestId::new(), allocation)?;
    store.observe_volume(replacement.id, VolumeState::Ready)?;
    assert_eq!(
        store
            .begin_run(request, input.clone(), source.clone())?
            .mounts[0]
            .volume,
        volume.id
    );
    let next = store.begin_run(RequestId::new(), input, source)?;
    assert_eq!(next.mounts[0].volume, replacement.id);
    Ok(())
}

#[test]
fn start_archives_outcomes_and_retry_never_changes_a_later_attempt()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let original = store.create(RequestId::new(), spec("restart"))?.instance;
    assert!(matches!(
        store.request(original.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Conflict(_))
    ));
    let first_result = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(7)),
    };
    store.observe(original.id, original.attempt, first_result.clone())?;
    let request = RequestId::new();
    let start = store.request(original.id, request, OperationKind::Start)?;
    let second = store.get("restart")?;
    assert_eq!(second.id, original.id);
    assert_eq!(second.spec, original.spec);
    assert_eq!(second.previous_attempt, Some(original.attempt));
    assert_ne!(second.attempt, original.attempt);
    assert_eq!(start.attempt, Some(second.attempt));
    assert!(!store.observe(
        original.id,
        original.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    assert_eq!(store.operation(start.id)?.state, OperationState::Pending);
    let second_result = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(23)),
    };
    store.observe(second.id, second.attempt, second_result.clone())?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    let third_start = store.request(original.id, RequestId::new(), OperationKind::Start)?;
    let third = store.get("restart")?;
    let retry = store.request(original.id, request, OperationKind::Start)?;
    assert_eq!(retry.id, start.id);
    assert_eq!(retry.attempt, Some(second.attempt));
    assert_eq!(retry.state, OperationState::Complete);
    assert_eq!(store.get("restart")?.attempt, third.attempt);
    let history = store.attempts("restart")?;
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].observed, first_result);
    assert_eq!(history[1].observed, second_result);
    assert_eq!(history[2].id, third.attempt);
    assert_eq!(
        store.operation(third_start.id)?.state,
        OperationState::Pending
    );
    assert!(store.attempt("restart", AttemptId::new()).is_err());
    assert!(matches!(
        store.request(original.id, request, OperationKind::Stop),
        Err(StoreError::Conflict(_))
    ));
    store.observe(
        third.id,
        third.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request(third.id, RequestId::new(), OperationKind::Remove)?;
    store.observe(third.id, third.attempt, ObservedState::Removed)?;
    let replacement = store.create(RequestId::new(), spec("restart"))?.instance;
    assert!(matches!(
        store.request(replacement.id, request, OperationKind::Start),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .request(original.id, request, OperationKind::Start)?
            .attempt,
        Some(second.attempt)
    );
    Ok(())
}

#[test]
fn legacy_operation_attempts_are_migrated_before_the_first_restart()
-> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let creation = store.create(RequestId::new(), spec("legacy"))?;
    let instance = creation.instance;
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    store.connection.execute(
        "UPDATE operations SET record=json_remove(record,'$.attempt')",
        [],
    )?;
    store.connection.pragma_update(None, "user_version", 6)?;
    store
        .connection
        .execute_batch("DROP TABLE controller_authority_cursor")?;
    drop(store);
    std::fs::remove_file(authority::journal_path(&path))?;
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store.operation(creation.operation.id)?.attempt,
        Some(instance.attempt)
    );
    store.request(instance.id, RequestId::new(), OperationKind::Start)?;
    assert_eq!(
        store.operation(creation.operation.id)?.attempt,
        Some(instance.attempt)
    );
    assert_eq!(
        store.operation(creation.operation.id)?.state,
        OperationState::Complete
    );
    Ok(())
}

#[test]
fn stop_intent_survives_reopen_and_stale_observations_cannot_resurrect_execution()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let instance = store.create(RequestId::new(), spec("hello"))?.instance;
    let request = RequestId::new();
    let stop = store.request(instance.id, request, OperationKind::Stop)?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(store.get("hello")?.desired, DesiredState::Stopped);
    assert_eq!(
        store.request(instance.id, request, OperationKind::Stop)?.id,
        stop.id
    );
    assert!(!store.observe(
        instance.id,
        AttemptId::new(),
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(!store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    assert_eq!(store.operation(stop.id)?.state, OperationState::Complete);
    Ok(())
}

#[test]
fn removal_preserves_request_tombstone_while_allowing_name_reuse()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&dir.path().join("controller.db"))?;
    let request = RequestId::new();
    let creation = store.create(request, spec("hello"))?;
    let old = creation.instance;
    store.observe(
        old.id,
        old.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let remove = store.request(old.id, RequestId::new(), OperationKind::Remove)?;
    assert_eq!(store.get("hello")?.observed, ObservedState::Deleting);
    store.observe(old.id, old.attempt, ObservedState::Removed)?;
    let new = store.create(RequestId::new(), spec("hello"))?.instance;
    assert_ne!(old.id, new.id);
    let retry = store.create(request, spec("hello"))?;
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert_eq!(retry.operation.id, creation.operation.id);
    assert_eq!(store.operation(remove.id)?.state, OperationState::Complete);
    assert_eq!(store.list()?.len(), 1);
    Ok(())
}

#[test]
fn worker_journal_is_independent_of_controller_lifetime() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let record = WorkerRecord {
        instance: InstanceId::new(),
        attempt: AttemptId::new(),
        host_boot_id: "boot".to_owned(),
        supervisor: None,
        observed: ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
        cleanup: crate::domain::CleanupState::Pending,
    };
    let path = dir.path().join("worker.db");
    WorkerJournal::open(&path)?.save(&record)?;
    let journal = WorkerJournal::open(&path)?;
    assert_eq!(
        journal.get(record.attempt)?.map(|r| r.instance),
        Some(record.instance)
    );
    Ok(())
}

#[test]
fn concurrent_creation_retries_converge_on_one_durable_attempt()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("controller.db");
    let mut first = ControllerStore::open(&path)?;
    let mut second = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let barrier = std::sync::Barrier::new(2);
    let (left, right) = std::thread::scope(|scope| {
        let barrier = &barrier;
        let left = scope.spawn(move || {
            barrier.wait();
            first.create(request, spec("hello"))
        });
        let right = scope.spawn(move || {
            barrier.wait();
            second.create(request, spec("hello"))
        });
        (left.join(), right.join())
    });
    let left = left.map_err(|_| "first creator panicked")??;
    let right = right.map_err(|_| "second creator panicked")??;
    assert_eq!(
        (left.instance.id, left.instance.attempt),
        (right.instance.id, right.instance.attempt)
    );
    assert_eq!(ControllerStore::open(&path)?.list()?.len(), 1);
    Ok(())
}

#[test]
fn repeated_stop_requests_all_complete_and_do_not_leave_creation_pending()
-> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&dir.path().join("controller.db"))?;
    let creation = store.create(RequestId::new(), spec("hello"))?;
    let instance = creation.instance;
    let first = store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
    let second = store.request(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert_eq!(store.operation(first.id)?.state, OperationState::Complete);
    assert_eq!(store.operation(second.id)?.state, OperationState::Complete);
    assert!(matches!(
        store.operation(creation.operation.id)?.state,
        OperationState::Failed { .. }
    ));
    Ok(())
}
