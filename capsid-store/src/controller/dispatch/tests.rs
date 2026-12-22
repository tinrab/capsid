use std::fs;

use capsid_authority::{Authority, CONTROLLER_SCHEMA};
use capsid_core::{Category, testing::Result};
use capsid_database::schema;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DesiredState, OperationKind, RequestId,
    execution::{ACTIVE_CAPACITY, Completion},
    logs::{LogStream, RetainedLog},
    time::{BootId, UnixMillis},
    worker::WorkerRecord,
};

use crate::{
    controller::dispatch::*,
    testing::{self, new_instance, small_spec, valid_name},
};

#[test]
fn test_accepted_execution_requires_current_assignment_acknowledgement_and_running_attempt()
-> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let instance = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    assert!(
        store
            .accepted_execution_instance(node, instance.id, instance.attempt, NonZeroU64::MIN)
            .is_err()
    );
    let command = store.worker_command(node, None)?.ok_or("missing command")?;
    assert!(
        store
            .accepted_execution_instance(node, instance.id, instance.attempt, command.sequence)
            .is_err()
    );
    store.worker_command(node, Some(&command.receipt()?))?;
    assert_eq!(
        store
            .accepted_execution_instance(node, instance.id, instance.attempt, command.sequence)?
            .id,
        instance.id
    );
    for (other_node, other_instance, other_attempt, other_command) in [
        (
            NodeId::new(),
            instance.id,
            instance.attempt,
            command.sequence,
        ),
        (node, InstanceId::new(), instance.attempt, command.sequence),
        (node, instance.id, AttemptId::new(), command.sequence),
        (
            node,
            instance.id,
            instance.attempt,
            NonZeroU64::new(command.sequence.get() + 1).ok_or("zero")?,
        ),
    ] {
        assert!(
            store
                .accepted_execution_instance(
                    other_node,
                    other_instance,
                    other_attempt,
                    other_command
                )
                .is_err()
        );
    }
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert!(
        store
            .accepted_execution_instance(node, instance.id, instance.attempt, command.sequence)
            .is_err()
    );
    Ok(())
}

#[test]
fn test_recovery_ownership_requires_exact_worker_instance_and_attempt_but_retains_collection()
-> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let instance = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    let proof = observation(
        &command,
        1,
        ObservedState::Stopped { outcome: None },
        CleanupState::TerminationConfirmed,
    )?;
    let connection = Connection::open_in_memory()?;
    schema::create(&connection, CONTROLLER_SCHEMA)?;
    let old = AttemptId::new();
    let save = |observation| -> Result {
        connection.execute(
            "INSERT OR REPLACE INTO execution_assignments VALUES (?1, ?2)",
            params![
                instance.id,
                serde_json::to_string(&Assignment {
                    collection: Some(Collection {
                        command: command.sequence,
                        attempts: vec![old]
                    }),
                    command: command.sequence,
                    fingerprint: "test".into(),
                    observation: Some(Observed {
                        sequence: NonZeroU64::MIN,
                        digest: "test".into(),
                        observation,
                    }),
                })?
            ],
        )?;
        Ok(())
    };
    save(proof.clone())?;
    assert!(
        recovery_ownership(&connection, &instance)?
            .ownership
            .is_some()
    );
    for mismatch in 0..6 {
        let mut other = proof.clone();
        match mismatch {
            0 => other.instance.id = InstanceId::new(),
            1 => other.instance.attempt = AttemptId::new(),
            2 => other.instance.worker = NodeId::new(),
            3 => other.ownership = None,
            4 => other.ownership.as_mut().ok_or("missing proof")?.instance = InstanceId::new(),
            _ => other.ownership.as_mut().ok_or("missing proof")?.attempt = AttemptId::new(),
        }
        save(other)?;
        let recovered = recovery_ownership(&connection, &instance)?;
        assert!(
            recovered.ownership.is_none(),
            "mismatch {mismatch} accepted"
        );
        assert_eq!(recovered.collection, [old]);
    }
    Ok(())
}

fn observation(
    command: &Command,
    sequence: u64,
    state: ObservedState,
    cleanup: CleanupState,
) -> Result<Observation> {
    let mut instance = command.instance.clone();
    instance.observed = state.clone();
    let ownership = Some(WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: BootId::new(),
        supervisor: None,
        observed: state,
        cleanup,
    });
    Ok(Observation {
        checkpoints: Vec::new(),
        lease: None,
        management: Vec::new(),
        collected: Vec::new(),
        sequence: NonZeroU64::new(sequence).ok_or("zero sequence")?,
        command_sequence: command.sequence,
        instance,
        ownership,
        held: None,
        completion: None,
    })
}

#[test]
fn test_command_retries_and_controller_recovery_preserve_the_original_pending_payload() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let node = NodeId::new();
    let request = RequestId::new();
    let created = store.create_instance(new_instance(request, small_spec("remote")).on(node))?;
    assert!(
        store
            .create_instance(new_instance(request, small_spec("remote")).on(NodeId::new()))
            .is_err()
    );
    let first = store.worker_command(node, None)?.ok_or("no command")?;
    assert_eq!(first.instance.id, created.instance.id);
    let bytes = serde_json::to_vec(&first)?;
    store.request_operation(
        created.instance.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    assert_eq!(
        serde_json::to_vec(&store.worker_command(node, None)?.ok_or("lost pending")?)?,
        bytes
    );
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        serde_json::to_vec(&store.worker_command(node, None)?.ok_or("lost pending")?)?,
        bytes
    );
    let received = first.receipt()?;
    let next = store
        .worker_command(node, Some(&received))?
        .ok_or("no stop")?;
    assert_eq!(next.sequence.get(), 2);
    assert_eq!(next.instance.desired, DesiredState::Stopped);
    assert!(store.worker_command(node, None).is_err());
    assert_eq!(
        store.find_instance("remote")?.attempt,
        created.instance.attempt
    );
    Ok(())
}

#[test]
fn test_observations_require_command_acceptance_and_terminal_proof_and_reject_conflicting_retries()
-> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let instance = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    let running = observation(
        &command,
        1,
        ObservedState::Running {
            application_ready: false,
            readiness: None,
            sidecars: Vec::new(),
        },
        CleanupState::Pending,
    )?;
    assert!(
        store
            .worker_observation(node, &running, UnixMillis::from_ms(1))
            .is_err()
    );
    store.worker_command(node, Some(&command.receipt()?))?;
    store.worker_observation(node, &running, UnixMillis::from_ms(1))?;
    assert!(matches!(
        store.find_instance("remote")?.observed,
        ObservedState::Running { .. }
    ));
    let mut conflict = running.clone();
    conflict.instance.observed = ObservedState::Stopped { outcome: None };
    assert!(
        store
            .worker_observation(node, &conflict, UnixMillis::from_ms(1))
            .is_err()
    );
    store.worker_observation(node, &running, UnixMillis::from_ms(1))?;
    let pending = observation(
        &command,
        2,
        ObservedState::Stopped { outcome: None },
        CleanupState::Pending,
    )?;
    store.worker_observation(node, &pending, UnixMillis::from_ms(1))?;
    assert!(matches!(
        store.find_instance("remote")?.observed,
        ObservedState::Running { .. }
    ));
    assert!(!store.restart_ready(&instance)?);
    let stopped = observation(
        &command,
        3,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
        CleanupState::TerminationConfirmed,
    )?;
    store.worker_observation(node, &stopped, UnixMillis::from_ms(1))?;
    assert!(matches!(
        store.find_instance("remote")?.observed,
        ObservedState::Stopped { .. }
    ));
    assert!(store.restart_ready(&instance)?);
    store.worker_observation(node, &running, UnixMillis::from_ms(1))?;
    assert!(matches!(
        store.find_instance("remote")?.observed,
        ObservedState::Stopped { .. }
    ));
    let accepted = command.receipt()?;
    let stop = store
        .worker_command(node, Some(&accepted))?
        .ok_or("no terminal intent")?;
    store.request_operation(
        instance.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let start = store
        .worker_command(node, Some(&stop.receipt()?))?
        .ok_or("no restart")?;
    let delayed = observation(
        &command,
        4,
        ObservedState::Stopped { outcome: None },
        CleanupState::TerminationConfirmed,
    )?;
    store.worker_observation(node, &delayed, UnixMillis::from_ms(1))?;
    assert_eq!(
        store.find_instance("remote")?.attempt,
        start.instance.attempt
    );
    assert!(matches!(
        store.find_instance("remote")?.observed,
        ObservedState::Pending { .. }
    ));
    assert!(
        store
            .worker_observation(NodeId::new(), &stopped, UnixMillis::from_ms(1))
            .is_err()
    );
    Ok(())
}

#[test]
fn test_completion_logs_cause_authoritative_removal_only_after_termination_proof() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let mut spec = small_spec("remote");
    spec.auto_remove = true;
    let instance = store
        .create_instance(new_instance(RequestId::new(), spec).on(node))?
        .instance;
    let command = store.worker_command(node, None)?.ok_or("no command")?;
    let receipt = command.receipt()?;
    store.worker_command(node, Some(&receipt))?;
    let mut completed = observation(
        &command,
        1,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
        CleanupState::TerminationConfirmed,
    )?;
    completed.completion = Some(Completion {
        application: RetainedLog {
            start: 0,
            end: 4,
            bytes: b"done".to_vec(),
        },
        serial: RetainedLog::default(),
    });
    store.worker_observation(node, &completed, UnixMillis::from_ms(1))?;
    assert_eq!(store.find_instance("remote")?.desired, DesiredState::Absent);
    store.worker_observation(node, &completed, UnixMillis::from_ms(1))?;
    let remove = store
        .worker_command(node, Some(&receipt))?
        .ok_or("no removal")?;
    assert_eq!(remove.instance.id, instance.id);
    assert_eq!(remove.instance.desired, DesiredState::Absent);
    assert_eq!(
        store
            .get_completion_log(instance.id, LogStream::Application)?
            .ok_or("no logs")?
            .bytes,
        b"done"
    );
    Ok(())
}

#[test]
fn test_controller_capacity_admission_prevents_an_unacceptable_command_from_blocking_node_control()
-> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let mut first = None;
    for index in 0..ACTIVE_CAPACITY {
        let mut value = small_spec("remote");
        value.name = valid_name(format!("assigned-{index}"));
        let request = RequestId::new();
        let created = store.create_instance(new_instance(request, value.clone()).on(node))?;
        if index == 0 {
            first = Some((request, value, created.instance));
        }
    }
    let request = RequestId::new();
    assert!(matches!(
        store.create_instance(new_instance(request, small_spec("remote")).on(node)),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    assert!(store.get_creation(request)?.is_none());
    let (original, specification, instance) = first.ok_or("missing first instance")?;
    assert_eq!(
        store
            .create_instance(new_instance(original, specification).on(node))?
            .instance
            .id,
        instance.id
    );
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
    // Stopped, it no longer counts, though the worker keeps it.
    store.create_instance(new_instance(request, small_spec("remote")).on(node))?;
    assert!(matches!(
        store.create_instance(new_instance(RequestId::new(), small_spec("another")).on(node)),
        Err(ref error) if error.category() == Category::QuotaExceeded
    ));
    Ok(())
}

#[test]
fn test_worker_commands_carry_checkpoint_work_and_fork_restores_and_progress_returns() -> Result {
    use capsid_model::checkpoint::{CreateRequest, State};

    let mut store = testing::store()?;
    let node = NodeId::new();
    let source = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let first = store.worker_command(node, None)?.ok_or("no command")?;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    let record = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "remote".into(),
            name: Some("parked".into()),
            keep_running: false,
        },
        UnixMillis::from_ms(1),
    )?;
    let capture = store
        .worker_command(node, Some(&first.receipt()?))?
        .ok_or("no capture command")?;
    assert_eq!(capture.instance.id, source.id);
    assert_eq!(
        capture
            .checkpoints
            .iter()
            .map(|work| work.id)
            .collect::<Vec<_>>(),
        [record.id]
    );
    let mut accepted = capture.receipt()?;
    store.worker_command(node, Some(&accepted))?;

    let mut progress = observation(
        &capture,
        1,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        CleanupState::Pending,
    )?;
    let mut captured = capture.checkpoints[0].clone();
    captured.state = State::Captured;
    progress.checkpoints = vec![captured];
    store.worker_observation(node, &progress, UnixMillis::from_ms(1))?;
    let mut ready = store.find_checkpoint("parked")?;
    assert_eq!(ready.state, State::Captured);

    ready.state = State::Ready;
    store.observe_checkpoint(&ready, UnixMillis::from_ms(1))?;
    let fork = store
        .create_instance(
            new_instance(RequestId::new(), small_spec("fork"))
                .on(node)
                .fork(record.id),
        )?
        .instance;
    let mut restore = None;
    for _ in 0..4 {
        let Some(command) = store.worker_command(node, Some(&accepted))? else {
            break;
        };
        accepted = command.receipt()?;
        if command.instance.id == source.id {
            assert_eq!(command.checkpoints, []);
        }
        if command.instance.id == fork.id {
            restore = command.restore;
        }
    }
    let restore = restore.ok_or("the fork's command has no restore")?;
    assert!(restore.fork && restore.checkpoint == record.id);
    Ok(())
}

#[test]
fn test_a_fork_on_another_worker_sends_no_export_and_an_operators_export_reaches_the_source()
-> Result {
    use capsid_model::checkpoint::{CreateRequest, Export, State};

    let mut store = testing::store()?;
    let (node, other) = (NodeId::new(), NodeId::new());
    let source = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let first = store.worker_command(node, None)?.ok_or("no command")?;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        UnixMillis::now(),
    )?;
    let record = store.create_checkpoint(
        &CreateRequest {
            request_id: RequestId::new(),
            instance: "remote".into(),
            name: Some("parked".into()),
            keep_running: false,
        },
        UnixMillis::from_ms(1),
    )?;
    let mut accepted = first.receipt()?;
    let mut drain = |store: &mut ControllerStore| -> Result<Vec<Command>> {
        let mut commands = Vec::new();
        while let Some(command) = store.worker_command(node, Some(&accepted))? {
            accepted = command.receipt()?;
            commands.push(command);
        }
        Ok(commands)
    };
    drain(&mut store)?;
    let mut ready = store.find_checkpoint("parked")?;
    ready.state = State::Ready;
    store.observe_checkpoint(&ready, UnixMillis::from_ms(1))?;
    drain(&mut store)?;

    store.create_instance(
        new_instance(RequestId::new(), small_spec("fork"))
            .on(other)
            .fork(record.id),
    )?;
    let mut sent = |store: &mut ControllerStore| -> Result<Vec<_>> {
        Ok(drain(store)?
            .into_iter()
            .filter(|command| command.instance.id == source.id)
            .flat_map(|command| command.checkpoints)
            .collect::<Vec<_>>())
    };
    assert_eq!(sent(&mut store)?, []);

    store.export_checkpoint("parked")?;
    let exports = sent(&mut store)?;
    assert_eq!(exports.len(), 1);
    assert_eq!(exports[0].export, Some(Export::Requested));
    Ok(())
}

#[test]
fn test_after_a_restore_a_worker_channel_adopts_its_receipt_and_names_strays() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let instance = store
        .create_instance(new_instance(RequestId::new(), small_spec("remote")).on(node))?
        .instance;
    let first = store.worker_command(node, None)?.ok_or("no command")?;
    store.worker_command(node, Some(&first.receipt()?))?;

    // The worker accepted two more commands from a controller whose history
    // the restore lost.
    let mut later = first.clone();
    later.sequence = NonZeroU64::new(3).ok_or("zero")?;
    let received = later.receipt()?;
    assert!(store.worker_command(node, Some(&received)).is_err());

    let tx = store.connection.write()?;
    tx.execute(
        "UPDATE execution_channels
         SET record = json_set(
            record, '$.adopt', json('true'), '$.restored', json('true'), '$.resend', json('true')
         )",
        [],
    )?;
    tx.commit()?;
    assert!(
        !store.take_worker_resend(node)?,
        "a resend waits for the adoption"
    );
    let next = store
        .worker_command(node, Some(&received))?
        .ok_or("no command after adoption")?;
    assert_eq!(next.sequence.get(), 4);
    assert_eq!(next.instance.id, instance.id);

    // An instance the restored controller never made is a stray.
    let mut unknown = observation(
        &later,
        1,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
        CleanupState::Pending,
    )?;
    unknown.instance.id = InstanceId::new();
    if let Some(ownership) = &mut unknown.ownership {
        ownership.instance = unknown.instance.id;
    }
    assert!(store.take_worker_resend(node)?);
    assert!(!store.take_worker_resend(node)?);
    store.worker_observation(node, &unknown, UnixMillis::from_ms(1))?;
    assert_eq!(store.worker_strays(node)?, [unknown.instance.id]);

    // Once the worker reports it stopped, it is no longer a stray.
    unknown.instance.observed = ObservedState::Stopped { outcome: None };
    store.worker_observation(node, &unknown, UnixMillis::from_ms(1))?;
    assert_eq!(store.worker_strays(node)?, []);
    Ok(())
}

#[test]
fn test_a_report_that_a_newer_poll_overtook_is_accepted() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    for name in ["first", "second"] {
        store.create_instance(new_instance(RequestId::new(), small_spec(name)).on(node))?;
    }
    let commands = store.worker_commands(node, None)?;
    let [first, second] = commands.as_slice() else {
        return Err("expected two commands".into());
    };
    let (first, second) = (first.receipt()?, second.receipt()?);
    store.worker_commands(node, Some(&second))?;

    store.worker_receipt(node, Some(&first))?;
    store.worker_receipt(node, None)?;
    assert!(store.worker_commands(node, Some(&second)).is_ok());
    assert!(
        store.worker_commands(node, Some(&first)).is_err(),
        "a worker that forgot a command was accepted"
    );
    Ok(())
}
