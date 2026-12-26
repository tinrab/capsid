use std::num::NonZeroU64;

use capsid_host::StateRoot;
use capsid_model::{EgressId, PolicyReference, time::UnixMillis};

use super::*;

#[test]
fn test_unknown_outcome_releases_resources_only_after_actual_termination_proof() -> Result {
    for vmm in [
        None,
        Some(ProcessState::Starting),
        Some(ProcessState::Running {
            process: capsid_host::process_identity(process::id())?,
        }),
        Some(ProcessState::Exited { code: None }),
    ] {
        let (_files, mut worker, _controller, instance, mut snapshot) =
            uncreated_attempt(EgressPolicy::Public)?;
        let terminated = matches!(vmm, Some(ProcessState::Exited { .. }));
        snapshot.observed = ObservedState::Unknown {
            reason: "network owner interrupted application execution".into(),
        };
        worker.journal.observe_execution(
            instance.id,
            instance.attempt,
            snapshot.observed.clone(),
        )?;
        let directory = worker.root.attempt(instance.attempt);
        if let Some(vmm) = vmm {
            if matches!(vmm, ProcessState::Running { .. }) {
                snapshot.supervisor.process = capsid_host::process_identity(process::id())?;
            }
            snapshot.runtime = vmm;
            capsid_host::atomic_json(&directory.status(), &snapshot)?;
        } else {
            // Missing metadata is not evidence that a previously admitted
            // execution stopped, even if its launch intent also vanished.
            fs::remove_file(directory.launch_intent())?;
            worker.journal.put_attempt(
                &WorkerRecord {
                    instance: instance.id,
                    attempt: instance.attempt,
                    host_boot_id: worker.boot,
                    supervisor: Some(snapshot.supervisor.process.clone()),
                    observed: snapshot.observed.clone(),
                    cleanup: CleanupState::Pending,
                },
                UnixMillis::now(),
            )?;
        }
        worker.reconcile()?;
        let retained = worker.journal.find_execution_instance(instance.id)?;
        assert!(matches!(retained.observed, ObservedState::Unknown { .. }));
        let record = worker
            .journal
            .get_attempt(instance.attempt)?
            .ok_or("missing owner")?;
        assert_eq!(
            record.cleanup,
            if terminated {
                CleanupState::TerminationConfirmed
            } else {
                CleanupState::Pending
            }
        );
        assert_eq!(
            worker
                .reservations(slice::from_ref(&retained), None)?
                .memory_mib,
            if terminated {
                0
            } else {
                reserved_memory(&retained.spec)?.memory_mib
            }
        );
        assert_eq!(retained.attempt, instance.attempt);
        assert!(worker.children.is_empty());
        if terminated {
            assert_eq!(retained.observed, snapshot.observed);
            worker.reconcile()?;
            assert_eq!(observed(&worker, instance.id)?, snapshot.observed);
        }
    }
    Ok(())
}

#[test]
fn test_dead_supervisor_stops_its_orphaned_vmm_without_changing_application_outcome() -> Result {
    let (_files, mut worker, _controller, instance, mut snapshot) =
        uncreated_attempt(EgressPolicy::Public)?;
    let mut child = TestProcess(Command::new("sleep").arg("30").spawn()?);
    snapshot.runtime = ProcessState::Running {
        process: capsid_host::process_identity(child.0.id())?,
    };
    snapshot.observed = ObservedState::Running {
        application_ready: true,
        readiness: None,
        sidecars: Vec::new(),
    };
    worker
        .journal
        .observe_execution(instance.id, instance.attempt, snapshot.observed.clone())?;
    let directory = worker.root.attempt(instance.attempt);
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        worker.reconcile()?;
        if child.0.try_wait()?.is_some() && worker.instance_terminated(&instance)? {
            break;
        }
        if Instant::now() >= deadline {
            return Err("orphaned VMM termination was not confirmed".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
    let retained = worker.journal.find_execution_instance(instance.id)?;
    assert!(matches!(retained.observed, ObservedState::Unknown { .. }));
    assert_eq!(retained.desired, DesiredState::Running);
    assert_eq!(retained.attempt, instance.attempt);
    assert!(directory.stop().exists());
    assert_eq!(
        worker
            .reservations(slice::from_ref(&retained), None)?
            .memory_mib,
        0
    );
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_missing_supervisor_metadata_keeps_stop_and_removal_ownership() -> Result {
    for action in [OperationKind::Stop, OperationKind::Remove] {
        let (_files, mut worker, mut controller, instance, _snapshot) =
            uncreated_attempt(EgressPolicy::None)?;
        let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
        let directory = worker.root.attempt(instance.attempt);
        fs::remove_file(directory.launch_intent())?;
        let private = worker.root.join("instances").join(instance.id.to_string());
        files::private_directory(&private)?;
        fs::write(private.join("private.ext4"), "retain execution data")?;
        let mut record = WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: worker.boot,
            supervisor: Some(capsid_host::process_identity(process.0.id())?),
            observed: ObservedState::Unknown {
                reason: "supervisor metadata disappeared".into(),
            },
            cleanup: CleanupState::Pending,
        };
        if action == OperationKind::Remove {
            // The controller asks for a removal only after this proof, which
            // the worker then loses.
            record.cleanup = CleanupState::TerminationConfirmed;
            worker.journal.observe_execution(
                instance.id,
                instance.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
        }
        worker.journal.put_attempt(&record, UnixMillis::now())?;
        controller.request(&mut worker, instance.id, action)?;
        record.cleanup = CleanupState::Pending;
        worker.journal.put_attempt(&record, UnixMillis::now())?;
        for supervisor_live in [true, false] {
            if !supervisor_live {
                process.0.kill()?;
                process.0.wait()?;
            }
            worker.reconcile()?;
            assert_eq!(
                worker
                    .journal
                    .get_attempt(instance.attempt)?
                    .ok_or("missing owner")?
                    .cleanup,
                CleanupState::Pending
            );
            assert_eq!(
                fs::read_to_string(private.join("private.ext4"))?,
                "retain execution data"
            );
            assert_ne!(observed(&worker, instance.id)?, ObservedState::Removed);
        }
    }
    Ok(())
}

#[test]
fn test_interrupted_cleanup_uses_durable_proof_after_supervisor_metadata_is_gone() -> Result {
    let temporary = tempfile::tempdir()?;
    let root = StateRoot::new(temporary.path().join("owned"));
    let mut worker = testing::worker(&root)?;
    let mut controller = Controller::enroll(&worker)?;
    let instance = controller.create(&mut worker, spec("cleanup"))?;
    controller.request(&mut worker, instance.id, OperationKind::Stop)?;
    worker.journal.observe_execution(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let mut record = WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: worker.boot,
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    };
    worker.journal.put_attempt(&record, UnixMillis::now())?;
    controller.request(&mut worker, instance.id, OperationKind::Remove)?;
    record.cleanup = CleanupState::Pending;
    worker.journal.put_attempt(&record, UnixMillis::now())?;
    let directory = root.attempt(instance.attempt);
    files::private_directory(&directory)?;
    fs::write(
        directory.launch_intent(),
        "supervisor metadata was removed first",
    )?;
    let private = root.join("instances").join(instance.id.to_string());
    files::private_directory(&private)?;
    fs::write(private.join("private.ext4"), "retained data")?;
    let unrelated = root.join("instances/unrelated");
    fs::write(&unrelated, "preserve")?;
    // No proof means an uncertain launch must retain its storage.
    worker.reconcile()?;
    assert!(private.exists());
    assert_ne!(observed(&worker, instance.id)?, ObservedState::Removed);
    record.cleanup = CleanupState::TerminationConfirmed;
    worker.journal.put_attempt(&record, UnixMillis::now())?;
    drop(worker);
    let mut reopened = testing::worker(&root)?;
    reopened.reconcile()?;
    assert_eq!(observed(&reopened, instance.id)?, ObservedState::Removed);
    assert!(!directory.exists());
    assert!(!private.exists());
    assert_eq!(fs::read_to_string(unrelated)?, "preserve");
    assert_eq!(
        reopened
            .journal
            .get_attempt(instance.attempt)?
            .map(|r| r.cleanup),
        Some(CleanupState::ResourcesRemoved)
    );
    Ok(())
}

#[test]
fn test_removing_an_instance_that_arrived_asleep_settles_no_attempt_of_another_worker() -> Result {
    let (_files, mut worker, mut controller, created, _) = uncreated_attempt(EgressPolicy::None)?;
    let request = NewInstance::new(
        RequestId::new(),
        InstanceSpec {
            name: valid_name("arrived"),
            ..created.spec
        },
        UnixMillis::now(),
    );
    let node = controller.session.node;
    let arrived = controller
        .store
        .create_instance(request.on(node))?
        .instance
        .id;
    let received = worker.journal.get_execution_receipt()?;
    let mut command = controller
        .store
        .worker_command(node, received.as_ref())?
        .ok_or("no command")?;
    assert_eq!(command.instance.id, arrived);
    command.instance.arrived = true;
    command.instance.desired = DesiredState::Absent;
    command.instance.spec.egress = EgressPolicy::Restricted(PolicyReference {
        id: EgressId::new(),
        revision: NonZeroU64::MIN,
    });
    accept_execution(
        &mut worker.journal,
        &Delivery {
            session: controller.session,
            command,
        },
    )?;
    worker.reconcile()?;
    assert_eq!(observed(&worker, arrived)?, ObservedState::Removed);
    Ok(())
}
