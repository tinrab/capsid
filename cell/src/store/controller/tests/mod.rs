mod remote_history;
mod run_intent;

use std::error::Error;

use super::*;
use crate::{
    domain::{
        AttemptId, DesiredState, InstanceSpec, Launch, NamedCreation, NodeId, ObservedState,
        OperationKind, OperationState, PreparationId, RequestId, RunSpec, Runtime, Source,
        StartupStage, VolumeMount, VolumeMountRequest,
    },
    host::StateLayout,
    logs::{COMPLETION_RETENTION, LOG_CAPACITY, LogStream, RetainedLog},
    runs::RunSource,
    store::WorkerJournal,
    volume::{VolumeSpec, VolumeState},
    worker::{CleanupState, WorkerRecord},
};

#[test]
fn test_volume_location_binds_replays_and_partitions_provisioning_capacity()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let node = NodeId::new();
    let request = RequestId::new();
    let spec = VolumeSpec {
        runtime: Default::default(),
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
    for changed in [None, Some(NodeId::new())] {
        assert!(matches!(
            store.create_volume_on(request, spec.clone(), changed),
            Err(StoreError::Conflict(_))
        ));
        assert!(matches!(
            store.replay_create_volume(request, &spec, changed),
            Err(StoreError::Conflict(_))
        ));
    }
    assert_eq!(store.find_volume(first.id)?.worker, Some(node));
    Ok(())
}

#[test]
fn test_mounted_volume_location_must_match_execution_target() -> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let node = NodeId::new();
    let volume = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            runtime: Default::default(),
            filesystem: crate::volume::Filesystem::Ext4,
            name: "data".into(),
            size_mib: 32,
            uid: 0,
            gid: 0,
        },
        Some(node),
    )?;
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let mounts = [VolumeMount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    validate_placed_mounts(&store.connection, &mounts, Some(node))?;
    for wrong in [None, Some(NodeId::new())] {
        assert!(matches!(
            validate_placed_mounts(&store.connection, &mounts, wrong),
            Err(StoreError::Conflict(_))
        ));
    }
    let local = store.create_volume(
        RequestId::new(),
        VolumeSpec {
            runtime: Default::default(),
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
fn test_upload_bindings_survive_removal_and_reopen_and_keep_existing_receipts_at_capacity()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let original = store
        .create_instance(NewInstance::new(RequestId::new(), spec("copy")))?
        .instance;
    let action = cell_protocol::copy::Action::Upload {
        path: b"/data".to_vec(),
        identity: cell_protocol::ContentDigest::of(b"a"),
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
        identity: cell_protocol::ContentDigest::of(b"a"),
    };
    assert!(store.bind_copy(first, original.id, &changed).is_err());
    store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(original.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(original.id, original.attempt, ObservedState::Removed)?;
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
    let replacement = reopened
        .create_instance(NewInstance::new(RequestId::new(), spec("copy")))?
        .instance;
    assert_ne!(replacement.id, original.id);
    assert!(reopened.bind_copy(first, replacement.id, &action).is_err());
    reopened.bind_copy(first, original.id, &action)?;
    reopened.bind_copy(RequestId::new(), replacement.id, &action)?;
    Ok(())
}

use crate::domain::Resources;

#[test]
fn test_known_exit_cannot_be_replaced_by_a_weaker_or_conflicting_observation()
-> Result<(), Box<dyn Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec("known-exit")))?
        .instance;
    let known = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(19)),
    };
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.observe_instance(instance.id, instance.attempt, known.clone())?);
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None }
    )?);
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0))
        }
    )?);
    assert_eq!(store.find_instance(instance.id)?.observed, known);
    Ok(())
}

#[test]
fn test_known_startup_failure_keeps_its_diagnostic_during_termination_recovery()
-> Result<(), Box<dyn Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec("known-failure")))?
        .instance;
    let known = ObservedState::Failed {
        code: None,
        stage: StartupStage::Application,
        reason: "executable missing".into(),
    };
    store.observe_instance(instance.id, instance.attempt, known.clone())?;
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None }
    )?);
    assert_eq!(store.find_instance(instance.id)?.observed, known);
    Ok(())
}

#[test]
fn test_automatic_completion_survives_reopen_and_name_reuse_without_reexecuting()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let mut input = spec("ephemeral");
    input.auto_remove = true;
    let created = store.create_instance(NewInstance::new(request, input.clone()))?;
    let id = created.instance.id;
    let attempt = created.instance.attempt;
    let observed = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(23)),
    };
    store.observe_instance(id, attempt, observed.clone())?;
    let mut app = RetainedLog::default();
    app.append(9, b"once\n")?;
    let mut serial = RetainedLog::default();
    serial.append(0, b"boot\n")?;
    assert!(store.begin_auto_remove(id, attempt, &app, &serial)?);
    let pending = store.find_instance(id)?;
    assert_eq!(pending.desired, DesiredState::Absent);
    assert_eq!(pending.observed, ObservedState::Deleting);
    assert_eq!(
        store.find_operation(pending.operation)?.action,
        OperationKind::Remove
    );
    assert!(!store.begin_auto_remove(id, attempt, &Default::default(), &Default::default())?);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store
            .get_completion_log(id, LogStream::Application)?
            .ok_or("missing log")?
            .bytes,
        b"once\n"
    );
    assert_eq!(
        store
            .get_completion_log(id, LogStream::Serial)?
            .ok_or("missing serial")?
            .bytes,
        b"boot\n"
    );
    store.observe_instance(id, attempt, ObservedState::Removed)?;
    let replacement = store
        .create_instance(NewInstance::new(RequestId::new(), spec("ephemeral")))?
        .instance;
    assert_ne!(replacement.id, id);
    assert_eq!(
        store
            .create_instance(NewInstance::new(request, input.clone()))?
            .instance
            .id,
        id
    );
    assert_eq!(
        store.find_attempt(&id.to_string(), attempt)?.observed,
        observed
    );
    assert_eq!(
        store.find_operation(created.operation.id)?.state,
        OperationState::Complete
    );
    input.auto_remove = false;
    assert!(
        store
            .create_instance(NewInstance::new(request, input))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_receipt_and_removal_intent_roll_back_together_when_the_transaction_fails()
-> Result<(), Box<dyn Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut input = spec("atomic");
    input.auto_remove = true;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), input))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.connection.execute_batch_unreplicated(
        "CREATE TRIGGER deny_remove BEFORE INSERT ON operations WHEN
        json_extract(NEW.record,'$.action')='remove' BEGIN SELECT
        RAISE(ABORT,'injected removal failure'); END;",
    )?;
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
    let retained = store.find_instance(instance.id)?;
    assert!(retained.completion.is_none());
    assert_eq!(retained.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .connection
            .query_row("SELECT COUNT(*) FROM completion_logs", [], |row| row
                .get::<_, i64>(0))?,
        0
    );
    store
        .connection
        .execute_batch_unreplicated("DROP TRIGGER deny_remove")?;
    assert!(store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default()
    )?);
    Ok(())
}

#[test]
fn test_unknown_or_active_attempts_cannot_complete_and_auto_remove_policy_forbids_start()
-> Result<(), Box<dyn Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut input = spec("unknown");
    input.auto_remove = true;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), input))?
        .instance;
    assert!(!store.begin_auto_remove(
        instance.id,
        instance.attempt,
        &Default::default(),
        &Default::default()
    )?);
    store.observe_instance(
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
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(
        store
            .request_operation(instance.id, RequestId::new(), OperationKind::Start)
            .is_err()
    );
    assert!(!store.begin_auto_remove(
        instance.id,
        AttemptId::new(),
        &Default::default(),
        &Default::default()
    )?);
    let bad = RetainedLog {
        start: 0,
        end: 10,
        bytes: vec![1],
    };
    assert!(
        store
            .begin_auto_remove(instance.id, instance.attempt, &bad, &Default::default())
            .is_err()
    );
    assert!(store.find_instance(instance.id)?.completion.is_none());
    Ok(())
}

#[test]
fn test_bounded_completion_eviction_preserves_offsets_and_actual_outcomes()
-> Result<(), Box<dyn Error>> {
    let mut store = ControllerStore::open(Path::new(":memory:"))?;
    let mut first = None;
    let mut app = RetainedLog::default();
    app.append(0, &vec![240; LOG_CAPACITY + 4])?;
    for index in 0..=COMPLETION_RETENTION {
        let mut input = spec(&format!("bounded-{index}"));
        input.auto_remove = true;
        let instance = store
            .create_instance(NewInstance::new(RequestId::new(), input))?
            .instance;
        if first.is_none() {
            first = Some(instance.id);
        }
        store.observe_instance(
            instance.id,
            instance.attempt,
            ObservedState::Stopped {
                outcome: Some(cell_protocol::ExitOutcome::Code(37)),
            },
        )?;
        assert!(store.begin_auto_remove(instance.id, instance.attempt, &app, &app)?);
        store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
    }
    let (rows, bytes): (i64, i64) = store.connection.query_row(
        "SELECT COUNT(*), SUM(length(application)+length(serial)) FROM completion_logs",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(rows, COMPLETION_RETENTION as i64);
    assert_eq!(bytes, (2 * LOG_CAPACITY * COMPLETION_RETENTION) as i64);
    let id = first.ok_or("missing first result")?;
    let evicted = store
        .get_completion_log(id, LogStream::Application)?
        .ok_or("missing completion")?;
    assert!(evicted.bytes.is_empty());
    assert_eq!(evicted.end, (LOG_CAPACITY + 4) as u64);
    assert!(matches!(
        evicted.chunk(0),
        cell_protocol::GuestResult::Logs {
            truncated: true,
            ..
        }
    ));
    assert!(matches!(
        store.list_attempts(id)?[0].observed,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(37))
        }
    ));
    Ok(())
}

fn spec(name: &str) -> InstanceSpec {
    InstanceSpec {
        isolation: Default::default(),
        runtime: Runtime::Firecracker,
        workspaces: Vec::new(),
        private_network: None,
        secret_environment: Default::default(),
        ledgers: Default::default(),
        children: None,
        restart: Default::default(),
        auto_remove: false,
        mounts: Vec::new(),
        egress: Default::default(),
        published_ports: Vec::new(),
        name: name.to_owned(),
        image: "image".to_owned(),
        argv: vec!["/app/hello".to_owned()],
        environment: Default::default(),
        process: Default::default(),
        resources: Resources::default(),
    }
}

fn named(name: &str) -> Result<NamedCreation, Box<dyn Error>> {
    Ok(NamedCreation {
        run: RunSpec {
            name: name.to_owned(),
            auto_remove: false,
            launch: Launch::new(Source::Image("local-name".to_owned())),
        },
        manifest: cell_protocol::ContentDigest::read(b"original manifest".as_slice())?,
    })
}

#[test]
fn test_named_creation_pins_resolution_and_input_after_reopen_and_removal()
-> Result<(), Box<dyn Error>> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let request = RequestId::new();
    let input = named("original")?;
    let original =
        store.create_instance(NewInstance::new(request, spec("original")).run(input.clone()))?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(
        original.instance.id,
        RequestId::new(),
        OperationKind::Remove,
    )?;
    store.observe_instance(
        original.instance.id,
        original.instance.attempt,
        ObservedState::Removed,
    )?;
    drop(store);
    let mut reopened = ControllerStore::open(&path)?;
    let retry = reopened
        .replay_create_run(request, &input.run)?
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
    changed_selection.manifest = cell_protocol::ContentDigest::read(b"new manifest".as_slice())?;
    let retried = reopened
        .create_instance(NewInstance::new(request, changed_resolution).run(changed_selection))?;
    assert_eq!(retried.instance.spec, original.instance.spec);
    assert_eq!(retried.instance.creation_input.as_ref(), Some(&input));
    let mut different = input.run.clone();
    different.launch.user = Some("0".to_owned());
    assert!(matches!(
        reopened.replay_create_run(request, &different),
        Err(StoreError::Conflict(_))
    ));
    assert!(matches!(
        reopened.replay_create_instance(request, &original.instance.spec),
        Err(StoreError::Conflict(_))
    ));
    assert!(reopened.list_instances()?.is_empty());
    Ok(())
}

#[test]
fn test_creation_retry_survives_database_reopen_without_allocating_another_attempt()
-> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().controller_db();
    let request = RequestId::new();
    let first =
        ControllerStore::open(&path)?.create_instance(NewInstance::new(request, spec("hello")))?;
    let mut reopened = ControllerStore::open(&path)?;
    let retry = reopened.create_instance(NewInstance::new(request, spec("hello")))?;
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
    assert_eq!(reopened.list_instances()?.len(), 1);
    assert!(matches!(
        reopened.create_instance(NewInstance::new(request, spec("other"))),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn test_volume_requests_retain_identity_through_capacity_limits_deletion_and_name_reuse()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let spec = VolumeSpec {
        runtime: Default::default(),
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
        store.find_volume("data"),
        Err(StoreError::NotFound {
            resource: Resource::Volume,
            ..
        })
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
    assert_eq!(store.find_volume("data")?.id, replacement.id);
    assert_eq!(store.find_volume("data")?.state, VolumeState::Creating);
    Ok(())
}

#[test]
fn test_pending_runs_pin_volume_ids_and_stopped_instances_keep_deletion_references()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let allocation = VolumeSpec {
        runtime: Default::default(),
        filesystem: crate::volume::Filesystem::Ext4,
        name: "data".into(),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume(RequestId::new(), allocation.clone())?;
    store.observe_volume(volume.id, VolumeState::Ready)?;
    let mut input = named("pending")?.run;
    input.launch.mounts = vec![VolumeMountRequest {
        volume: "data".into(),
        target: "/data".into(),
        read_only: false,
    }];
    let request = RequestId::new();
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    let intent = store.begin_run(request, input.clone(), source.clone())?;
    assert_eq!(intent.mounts[0].volume, volume.id);
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert!(store.remove_volume("data", RequestId::new()).is_err());
    store.cancel_run(request)?;
    let mut selected = spec("retained");
    selected.mounts = intent.mounts.clone();
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), selected))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.remove_volume("data", RequestId::new()).is_err());
    let aliased = vec![
        input.launch.mounts[0].clone(),
        VolumeMountRequest {
            volume: volume.id.to_string(),
            target: "/other".into(),
            read_only: true,
        },
    ];
    assert!(store.resolve_mounts(&aliased).is_err());
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(instance.id, instance.attempt, ObservedState::Removed)?;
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
fn test_start_archives_outcomes_and_retry_never_changes_a_later_attempt()
-> Result<(), Box<dyn Error>> {
    let root = tempfile::tempdir()?;
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let original = store
        .create_instance(NewInstance::new(RequestId::new(), spec("restart")))?
        .instance;
    assert!(matches!(
        store.request_operation(original.id, RequestId::new(), OperationKind::Start),
        Err(StoreError::Conflict(_))
    ));
    let first_result = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(7)),
    };
    store.observe_instance(original.id, original.attempt, first_result.clone())?;
    let request = RequestId::new();
    let start = store.request_operation(original.id, request, OperationKind::Start)?;
    let second = store.find_instance("restart")?;
    assert_eq!(second.id, original.id);
    assert_eq!(second.spec, original.spec);
    assert_eq!(second.previous_attempt, Some(original.attempt));
    assert_ne!(second.attempt, original.attempt);
    assert_eq!(start.attempt, Some(second.attempt));
    assert!(!store.observe_instance(
        original.id,
        original.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    assert_eq!(
        store.find_operation(start.id)?.state,
        OperationState::Pending
    );
    let second_result = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(23)),
    };
    store.observe_instance(second.id, second.attempt, second_result.clone())?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    let third_start =
        store.request_operation(original.id, RequestId::new(), OperationKind::Start)?;
    let third = store.find_instance("restart")?;
    let retry = store.request_operation(original.id, request, OperationKind::Start)?;
    assert_eq!(retry.id, start.id);
    assert_eq!(retry.attempt, Some(second.attempt));
    assert_eq!(retry.state, OperationState::Complete);
    assert_eq!(store.find_instance("restart")?.attempt, third.attempt);
    let history = store.list_attempts("restart")?;
    assert_eq!(history.len(), 3);
    assert_eq!(history[0].observed, first_result);
    assert_eq!(history[1].observed, second_result);
    assert_eq!(history[2].id, third.attempt);
    assert_eq!(
        store.find_operation(third_start.id)?.state,
        OperationState::Pending
    );
    assert!(store.find_attempt("restart", AttemptId::new()).is_err());
    assert!(matches!(
        store.request_operation(original.id, request, OperationKind::Stop),
        Err(StoreError::Conflict(_))
    ));
    store.observe_instance(
        third.id,
        third.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(third.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(third.id, third.attempt, ObservedState::Removed)?;
    let replacement = store
        .create_instance(NewInstance::new(RequestId::new(), spec("restart")))?
        .instance;
    assert!(matches!(
        store.request_operation(replacement.id, request, OperationKind::Start),
        Err(StoreError::Conflict(_))
    ));
    assert_eq!(
        store
            .request_operation(original.id, request, OperationKind::Start)?
            .attempt,
        Some(second.attempt)
    );
    Ok(())
}

#[test]
fn test_stop_intent_survives_reopen_and_stale_observations_cannot_resurrect_execution()
-> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec("hello")))?
        .instance;
    let request = RequestId::new();
    let stop = store.request_operation(instance.id, request, OperationKind::Stop)?;
    drop(store);
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(store.find_instance("hello")?.desired, DesiredState::Stopped);
    assert_eq!(
        store
            .request_operation(instance.id, request, OperationKind::Stop)?
            .id,
        stop.id
    );
    assert!(!store.observe_instance(
        instance.id,
        AttemptId::new(),
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(!store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            readiness: None,
            application_ready: true
        }
    )?);
    assert_eq!(
        store.find_operation(stop.id)?.state,
        OperationState::Complete
    );
    Ok(())
}

#[test]
fn test_removal_preserves_request_tombstone_while_allowing_name_reuse() -> Result<(), Box<dyn Error>>
{
    let dir = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&dir.path().controller_db())?;
    let request = RequestId::new();
    let creation = store.create_instance(NewInstance::new(request, spec("hello")))?;
    let old = creation.instance;
    store.observe_instance(
        old.id,
        old.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let remove = store.request_operation(old.id, RequestId::new(), OperationKind::Remove)?;
    assert_eq!(
        store.find_instance("hello")?.observed,
        ObservedState::Deleting
    );
    store.observe_instance(old.id, old.attempt, ObservedState::Removed)?;
    let new = store
        .create_instance(NewInstance::new(RequestId::new(), spec("hello")))?
        .instance;
    assert_ne!(old.id, new.id);
    let retry = store.create_instance(NewInstance::new(request, spec("hello")))?;
    assert_eq!(retry.instance.observed, ObservedState::Removed);
    assert_eq!(retry.operation.id, creation.operation.id);
    assert_eq!(
        store.find_operation(remove.id)?.state,
        OperationState::Complete
    );
    assert_eq!(store.list_instances()?.len(), 1);
    Ok(())
}

#[test]
fn test_worker_journal_is_independent_of_controller_lifetime() -> Result<(), Box<dyn Error>> {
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
        cleanup: CleanupState::Pending,
    };
    let path = dir.path().worker_db();
    WorkerJournal::open(&path)?.put(&record)?;
    let journal = WorkerJournal::open(&path)?;
    assert_eq!(
        journal.get(record.attempt)?.map(|r| r.instance),
        Some(record.instance)
    );
    Ok(())
}

#[test]
fn test_repeated_stop_requests_all_complete_and_do_not_leave_creation_pending()
-> Result<(), Box<dyn Error>> {
    let dir = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&dir.path().controller_db())?;
    let creation = store.create_instance(NewInstance::new(RequestId::new(), spec("hello")))?;
    let instance = creation.instance;
    let first = store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    let second = store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert_eq!(
        store.find_operation(first.id)?.state,
        OperationState::Complete
    );
    assert_eq!(
        store.find_operation(second.id)?.state,
        OperationState::Complete
    );
    assert!(matches!(
        store.find_operation(creation.operation.id)?.state,
        OperationState::Failed { .. }
    ));
    Ok(())
}
