use std::{fs, slice};

use capsid_authority::Authority;
use capsid_core::testing::Result;
use capsid_host::StateRoot;
use capsid_model::{
    OperationKind, RequestId,
    cluster::Marks,
    execution::{self, Command},
    time::{BootId, UnixMillis},
    worker::{CleanupState, WorkerRecord},
};
use capsid_placement::{Candidate, node::Capability};
use capsid_protocol::copy;
use capsid_worker_journal::WorkerJournal;

use crate::{
    controller::{management::*, placement},
    testing::{
        accept_execution,
        management::{Fixture, NOW},
    },
};

#[test]
fn test_management_grant_replay_blocks_lifecycle_until_termination_and_preserves_app_result()
-> Result {
    let mut f = Fixture::create()?;
    let request = f.request()?;
    let lease = f.source.begin_management(&request, &f.report, NOW)?;
    assert_eq!(
        f.source
            .begin_management(&request, &f.report, NOW.after(1000))?
            .intent,
        lease.intent
    );
    assert!(!f.source.management_accepted(lease.intent.id)?);
    let original = f.source.find_instance("managed")?;
    for action in [OperationKind::Start, OperationKind::Remove] {
        assert!(matches!(
            f.source
                .request_operation(original.id, RequestId::new(), action, UnixMillis::now()),
            Err(ref error) if error.is_busy()
        ));
    }
    let command = f.deliver()?;
    assert_eq!(
        command.management.as_slice(),
        slice::from_ref(&lease.intent)
    );
    assert!(f.source.management_accepted(lease.intent.id)?);
    assert!(f.worker.management_busy(original.id)?);
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Ready,
    })?;
    f.send_observation()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    assert!(!f.worker.management_confirmed(lease.intent.id)?);
    assert!(matches!(
        f.source
            .request_operation(original.id, RequestId::new(), OperationKind::Start, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    f.send_observation()?;
    assert!(f.worker.management_confirmed(lease.intent.id)?);
    let unchanged = f.source.find_instance("managed")?;
    assert_eq!(unchanged.attempt, original.attempt);
    assert_eq!(unchanged.observed, original.observed);
    assert_eq!(unchanged.spec.argv, ["/bin/application"]);
    f.source.request_operation(
        original.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    f.deliver()?;
    assert_eq!(
        f.worker.find_execution_instance(original.id)?.desired,
        DesiredState::Running
    );
    Ok(())
}

#[test]
fn test_malformed_batch_cannot_partially_release_source_disk_or_change_parent_facts() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    let mut message = f.worker.list_execution_observations()?.remove(0);
    message.management.push(Observation {
        id: AttemptId::new(),
        state: State::Released {
            error: None,
            receipt: None,
        },
    });
    let before = f.source.find_instance("managed")?.observed;
    assert!(
        f.source
            .worker_observation(f.report.id, &message, UnixMillis::from_ms(1))
            .is_err()
    );
    assert_eq!(
        f.source.find_management_lease(lease.intent.id)?.state,
        State::Reserved
    );
    assert_eq!(f.source.find_instance("managed")?.observed, before);
    f.send_observation()?;
    assert!(
        f.source
            .find_management_lease(lease.intent.id)?
            .state
            .terminated()
    );
    Ok(())
}

#[test]
fn test_source_reconstruction_and_worker_reopen_preserve_close_and_unproven_ownership() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    f.source.close_management(lease.intent.id)?;
    f.deliver()?;
    f.send_observation()?;
    let controller = StateRoot::new(f.root.path()).controller_db();
    drop(f.source);
    fs::remove_file(&controller)?;
    f.source = ControllerStore::open(&Authority::isolated(&controller)?)?;
    drop(f.worker);
    f.worker = WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db())?;
    assert_eq!(
        f.source
            .find_management_lease(lease.intent.id)?
            .intent
            .desired,
        Desired::Closed
    );
    assert_eq!(
        f.worker.list_management_intents()?.remove(0).desired,
        Desired::Closed
    );
    assert!(f.worker.management_busy(request.instance)?);
    assert!(f.source.begin_management(&request, &f.report, NOW).is_err());
    assert_eq!(
        f.source.connection.query_row(
            "SELECT COUNT(*) FROM copy_requests WHERE request = ?1",
            [request.request_id],
            |row| row.get::<_, i64>(0)
        )?,
        1
    );
    Ok(())
}

#[test]
fn test_worker_refuses_reopen_mutation_dropped_ownership_and_application_id_collision() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    let original = f.delivery.clone();
    for mutation in 0..4 {
        let mut next = original.clone();
        next.command.sequence = original.command.sequence.checked_add(1).ok_or("sequence")?;
        match mutation {
            0 => next.command.management.clear(),
            1 => {
                next.command.management[0].expires_at =
                    original.command.management[0].expires_at.after(1);
            }
            2 => next.command.instance.desired = DesiredState::Running,
            _ => next.command.management[0].id = original.command.instance.attempt,
        }
        assert!(accept_execution(&mut f.worker, &next).is_err());
        assert!(f.worker.management_busy(original.command.instance.id)?);
        assert_eq!(
            f.worker
                .get_execution_receipt()?
                .ok_or("lost head")?
                .sequence,
            original.command.sequence
        );
    }
    f.source.close_management(lease.intent.id)?;
    f.deliver()?;
    let mut reopen = f.delivery.clone();
    reopen.command.sequence = reopen.command.sequence.checked_add(1).ok_or("sequence")?;
    reopen.command.management[0].desired = Desired::Open;
    assert!(accept_execution(&mut f.worker, &reopen).is_err());
    Ok(())
}

#[test]
fn test_receipt_becomes_replayable_only_with_matching_termination_proof_and_exact_ack() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    let receipt = copy::Receipt {
        request_id: request.request_id,
        identity: capsid_protocol::ContentDigest::of(b"b"),
        entries: 1,
        bytes: 5,
    };
    assert!(
        f.source
            .cached_management_upload(request.instance, request.request_id, &request.action)?
            .is_none()
    );
    let mut invalid = receipt.clone();
    invalid.request_id = RequestId::new();
    assert!(
        f.worker
            .record_management_receipt(lease.intent.id, &invalid)
            .is_err()
    );
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    invalid = receipt.clone();
    invalid.identity = capsid_protocol::ContentDigest::of(b"e");
    assert!(
        f.worker
            .record_management_receipt(lease.intent.id, &invalid)
            .is_err()
    );
    assert!(
        f.worker
            .observe_management(&Observation {
                id: lease.intent.id,
                state: State::Terminated {
                    error: None,
                    receipt: None
                }
            })
            .is_err()
    );
    let stale = f.worker.list_execution_observations()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: None,
            receipt: Some(receipt.clone()),
        },
    })?;
    for message in stale {
        assert!(!f.worker.acknowledge_execution(
            message.instance.id,
            message.instance.attempt,
            message.sequence
        )?);
    }
    assert!(!f.worker.management_confirmed(lease.intent.id)?);
    f.send_observation()?;
    assert_eq!(
        f.source
            .cached_management_upload(request.instance, request.request_id, &request.action)?,
        Some(receipt.clone())
    );
    assert!(f.worker.management_confirmed(lease.intent.id)?);
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    assert!(
        f.worker
            .observe_management(&Observation {
                id: lease.intent.id,
                state: State::Terminated {
                    error: Some("changed".into()),
                    receipt: Some(receipt)
                }
            })
            .is_err()
    );
    Ok(())
}

#[test]
fn test_released_helper_is_retired_and_cannot_reappear_as_helper_or_application() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Released {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let dropped = f.deliver()?;
    assert_eq!(dropped.management, []);
    assert_eq!(f.worker.list_management_intents()?, []);
    let mut resurrect = f.delivery.clone();
    resurrect.command.sequence = dropped.sequence.checked_add(1).ok_or("sequence")?;
    resurrect.command.management = vec![lease.intent.clone()];
    assert!(accept_execution(&mut f.worker, &resurrect).is_err());
    f.source.request_operation(
        lease.intent.instance,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let mut next = f
        .source
        .worker_command(f.report.id, f.worker.get_execution_receipt()?.as_ref())?
        .ok_or("no start")?;
    next.instance.attempt = lease.intent.id;
    let current = next
        .attempts
        .iter_mut()
        .find(|attempt| attempt.id != lease.intent.source_attempt)
        .ok_or("no current attempt")?;
    current.id = lease.intent.id;
    resurrect.command = next;
    assert!(accept_execution(&mut f.worker, &resurrect).is_err());
    Ok(())
}

#[test]
fn test_expiration_closes_without_releasing_disk_and_missing_worker_projection_is_not_recreated()
-> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.source.expire_management(lease.intent.expires_at)?;
    f.source
        .expire_management(lease.intent.expires_at.after(1))?;
    let closed = f.source.find_management_lease(lease.intent.id)?;
    assert_eq!(closed.intent.desired, Desired::Closed);
    assert_eq!(closed.intent.expires_at, lease.intent.expires_at);
    assert!(matches!(
        f.source.request_operation(
            lease.intent.instance,
            RequestId::new(),
            OperationKind::Remove, UnixMillis::now()),
        Err(ref error) if error.is_busy()
    ));
    f.worker
        .connection
        .execute("DROP TABLE execution_management", [])?;
    drop(f.worker);
    assert!(WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db()).is_err());
    Ok(())
}

#[test]
fn test_old_capability_insufficient_memory_and_disk_refuse_before_upload_binding() -> Result {
    let mut f = Fixture::create()?;
    let request = f.request()?;
    for failure in 0..3 {
        let mut report = f.report.clone();
        match failure {
            0 => {
                report.capabilities.remove(&Capability::Management);
            }
            1 => report.capacity.memory_total_mib = 512,
            _ => report.capacity.storage_available_bytes = 512 * 1024 * 1024,
        }
        assert!(f.source.begin_management(&request, &report, NOW).is_err());
        assert_eq!(
            f.source
                .connection
                .query_row("SELECT COUNT(*) FROM copy_requests", [], |row| row
                    .get::<_, i64>(0))?,
            0
        );
    }
    // One CPU is enough: management replaces the stopped one-CPU application.
    f.source.begin_management(&request, &f.report, NOW)?;
    Ok(())
}

#[test]
fn test_a_copy_into_a_stopped_sandbox_does_not_count_the_sandbox_s_memory() -> Result {
    let mut f = Fixture::create()?;
    let request = f.request()?;
    // The helper's 256 MiB and its supervisor's 128 MiB, beside the headroom.
    let mut report = f.report.clone();
    report.capacity.memory_total_mib = 512 + 256 + 128 - 1;
    assert!(f.source.begin_management(&request, &report, NOW).is_err());
    report.capacity.memory_total_mib += 1;
    f.source.begin_management(&request, &report, NOW)?;
    Ok(())
}

#[test]
fn test_failed_cleanup_never_becomes_a_successful_cached_upload() -> Result {
    let mut f = Fixture::create()?;
    let (request, lease) = f.grant()?;
    let receipt = copy::Receipt {
        request_id: request.request_id,
        identity: capsid_protocol::ContentDigest::of(b"b"),
        entries: 1,
        bytes: 5,
    };
    f.worker
        .record_management_receipt(lease.intent.id, &receipt)?;
    f.worker.observe_management(&Observation {
        id: lease.intent.id,
        state: State::Terminated {
            error: Some("helper ended without clean result".into()),
            receipt: Some(receipt),
        },
    })?;
    f.send_observation()?;
    assert!(
        f.source
            .cached_management_upload(request.instance, request.request_id, &request.action)?
            .is_none()
    );
    Ok(())
}

#[test]
fn test_empty_management_fields_preserve_existing_wire_bytes_and_command_fingerprint() -> Result {
    let mut f = Fixture::create()?;
    let command = &f.delivery.command;
    let bytes = serde_json::to_vec(command)?;
    let mut legacy = serde_json::to_value(command)?;
    assert!(legacy.get("management").is_none());
    legacy
        .as_object_mut()
        .ok_or("not object")?
        .insert("management".into(), serde_json::json!([]));
    let parsed: Command = serde_json::from_value(legacy)?;
    assert_eq!(bytes, serde_json::to_vec(&parsed)?);
    assert!(
        f.source
            .worker_command(f.report.id, f.worker.get_execution_receipt()?.as_ref())?
            .is_none()
    );
    let observation = execution::Observation {
        checkpoints: Vec::new(),
        lease: None,
        management: Vec::new(),
        collected: Vec::new(),
        sequence: NonZeroU64::MIN,
        command_sequence: NonZeroU64::MIN,
        instance: command.instance.clone(),
        ownership: None,
        held: None,
        completion: None,
    };
    assert!(
        serde_json::to_value(observation)?
            .get("management")
            .is_none()
    );
    Ok(())
}

#[test]
fn test_scratch_slots_survive_termination_and_released_slot_can_be_replaced_in_one_command()
-> Result {
    let mut f = Fixture::create()?;
    let (_, first) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: first.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let (_, second) = f.grant()?;
    f.worker.observe_management(&Observation {
        id: second.intent.id,
        state: State::Terminated {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let third = f.request()?;
    assert!(matches!(
        f.source.begin_management(&third, &f.report, NOW),
        Err(ref error) if error.is_busy()
    ));
    assert_eq!(f.worker.list_management_intents()?.len(), 2);
    f.worker.observe_management(&Observation {
        id: first.intent.id,
        state: State::Released {
            error: None,
            receipt: None,
        },
    })?;
    f.send_observation()?;
    let grant = f.source.begin_management(&third, &f.report, NOW)?;
    let command = f.deliver()?;
    assert_eq!(command.management.len(), 2);
    assert!(
        !command
            .management
            .iter()
            .any(|intent| intent.id == first.intent.id)
    );
    assert!(
        command
            .management
            .iter()
            .any(|intent| intent.id == grant.intent.id)
    );
    assert_eq!(f.worker.list_management_intents()?.len(), 2);
    Ok(())
}

#[test]
fn test_stale_application_and_unproven_cleanup_are_rejected_before_a_grant_or_upload_binding()
-> Result {
    let mut f = Fixture::create()?;
    let mut request = f.request()?.into_inner();
    request.expected_attempt = AttemptId::new();
    let stale = Valid::create(request)?;
    assert!(f.source.begin_management(&stale, &f.report, NOW).is_err());
    let request = f.request()?;
    // A terminal guest observation without worker cleanup proof is insufficient.
    let mut message = f.worker.list_execution_observations()?;
    assert_eq!(message, [] as [execution::Observation; 0]);
    let parent = f.worker.find_execution_instance(request.instance)?;
    f.worker.put_attempt(
        &WorkerRecord {
            instance: parent.id,
            attempt: parent.attempt,
            host_boot_id: BootId::new(),
            supervisor: None,
            observed: parent.observed.clone(),
            cleanup: CleanupState::Pending,
        },
        UnixMillis::now(),
    )?;
    message = f.worker.list_execution_observations()?;
    assert_eq!(message.len(), 1);
    f.send_observation()?;
    assert!(f.source.begin_management(&request, &f.report, NOW).is_err());
    assert_eq!(
        f.source
            .connection
            .query_row("SELECT COUNT(*) FROM copy_requests", [], |row| row
                .get::<_, i64>(0))?,
        0
    );
    Ok(())
}

#[test]
fn test_placement_charges_management_memory_until_termination_and_scratch_until_release() -> Result
{
    for memory_bound in [true, false] {
        let mut f = Fixture::create()?;
        let mut report = f.report.clone();
        (report.capacity.logical_cpus, report.capacity.vcpus) = (2, 2);
        if memory_bound {
            report.capacity.memory_total_mib = 512 + 600;
        } else {
            report.capacity.storage_available_bytes = (512 + 300) * 1024 * 1024;
        }
        let mut spec = f.source.find_instance("managed")?.spec;
        if memory_bound {
            spec.resources.memory_mib += 256;
        }

        let candidates = [Candidate {
            node: report.id,
            marks: Marks::default(),
            report: report.clone(),
        }];
        assert_eq!(
            placement::select_worker(&f.source.connection, RequestId::new(), &spec, &candidates)?,
            report.id
        );
        let request = f.request()?;
        let lease = f.source.begin_management(&request, &report, NOW)?;
        f.deliver()?;
        assert!(matches!(
            placement::select_worker(&f.source.connection, RequestId::new(), &spec, &candidates),
            Err(StoreError::Unplaced(_))
        ));
        f.worker.observe_management(&Observation {
            id: lease.intent.id,
            state: State::Terminated {
                error: None,
                receipt: None,
            },
        })?;
        f.send_observation()?;
        let after =
            placement::select_worker(&f.source.connection, RequestId::new(), &spec, &candidates);
        if memory_bound {
            assert_eq!(after?, report.id);
        } else {
            assert!(matches!(after, Err(StoreError::Unplaced(_))));
        }
        f.worker.observe_management(&Observation {
            id: lease.intent.id,
            state: State::Released {
                error: None,
                receipt: None,
            },
        })?;
        f.send_observation()?;
        assert_eq!(
            placement::select_worker(&f.source.connection, RequestId::new(), &spec, &candidates)?,
            report.id
        );
    }
    Ok(())
}

#[test]
fn test_missing_current_launch_marker_is_refused_without_silently_repairing_ownership() -> Result {
    let mut f = Fixture::create()?;
    let (_, lease) = f.grant()?;
    f.worker.start_management(lease.intent.id)?;
    f.worker.connection.execute(
        "UPDATE execution_management SET record = json_remove(record, '$.started')",
        [],
    )?;
    drop(f.worker);
    assert!(WorkerJournal::open(&StateRoot::new(f.root.path()).worker_db()).is_err());
    let raw = Connection::open(StateRoot::new(f.root.path()).worker_db())?;
    assert!(raw.query_row(
        "SELECT json_type(record, '$.started') IS NULL FROM execution_management",
        [],
        |row| row.get::<_, bool>(0)
    )?);
    Ok(())
}
