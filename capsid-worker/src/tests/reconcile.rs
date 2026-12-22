use std::num::NonZeroU64;

use capsid_host::StateRoot;
use capsid_model::{PolicyReference, time::UnixMillis};
use uuid::Uuid;

use super::*;

#[test]
fn test_network_memory_is_reserved_until_termination_proof_and_stays_released() -> Result {
    let (_files, mut worker, _controller, instance, mut snapshot) =
        uncreated_attempt(EgressPolicy::Public)?;
    let mut isolated_spec = instance.spec.clone();
    isolated_spec.egress = EgressPolicy::None;
    let isolated = reserved_memory_mib(&isolated_spec)?;
    let public = reserved_memory_mib(&instance.spec)?;
    assert_eq!(public - isolated, 768);
    let mut private = isolated_spec.clone();
    private.private_network = Some(Attachment {
        network: NetworkId::new(),
        provide: vec![],
        allow: vec![],
        callers: vec![],
        http: Vec::new(),
    });
    assert_eq!(reserved_memory_mib(&private)? - isolated, 832);
    private.egress = EgressPolicy::Public;
    assert_eq!(reserved_memory_mib(&private)? - public, 64);

    let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
    snapshot.supervisor.process = capsid_host::process_identity(process.0.id())?;
    snapshot.runtime = ProcessState::Running {
        process: snapshot.supervisor.process.clone(),
    };
    snapshot.observed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
    };
    let path = worker.root.attempt(instance.attempt).status();
    capsid_host::atomic_json(&path, &snapshot)?;
    worker.reconcile()?;
    // An application exit does not prove its VMM or DNS workers have ended.
    assert_eq!(
        worker
            .reservations(slice::from_ref(&instance), None)?
            .memory_mib,
        public
    );
    process.0.kill()?;
    process.0.wait()?;
    snapshot.runtime = ProcessState::Exited { code: Some(0) };
    capsid_host::atomic_json(&path, &snapshot)?;
    worker.reconcile()?;
    assert_eq!(
        worker
            .reservations(slice::from_ref(&instance), None)?
            .memory_mib,
        0
    );
    worker.reconcile()?;
    assert_eq!(
        worker
            .reservations(slice::from_ref(&instance), None)?
            .memory_mib,
        0
    );
    assert_eq!(
        worker
            .journal
            .get(instance.attempt)?
            .map(|record| record.cleanup),
        Some(CleanupState::TerminationConfirmed)
    );
    assert_eq!(observed(&worker, instance.id)?, snapshot.observed);
    Ok(())
}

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
            worker.journal.put(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: worker.boot,
                supervisor: Some(snapshot.supervisor.process.clone()),
                observed: snapshot.observed.clone(),
                cleanup: CleanupState::Pending,
            })?;
        }
        worker.reconcile()?;
        let retained = worker.journal.find_execution_instance(instance.id)?;
        assert!(matches!(retained.observed, ObservedState::Unknown { .. }));
        let record = worker
            .journal
            .get(instance.attempt)?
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
                reserved_memory_mib(&retained.spec)?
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

// A launch that fails at once writes its final status and exits between the
// worker reading the status and checking the supervisor.
#[test]
fn test_a_supervisor_that_exited_after_the_status_was_read_keeps_its_final_outcome() -> Result {
    let (_files, mut worker, _controller, instance, mut snapshot) =
        uncreated_attempt(EgressPolicy::None)?;
    let stale = Snapshot {
        runtime: ProcessState::Starting,
        ..snapshot.clone()
    };
    snapshot.runtime = ProcessState::Exited { code: Some(1) };
    snapshot.observed = ObservedState::Failed {
        stage: StartupStage::Application,
        category: None,
        reason: "launch failed".into(),
    };
    let directory = worker.root.attempt(instance.attempt);
    capsid_host::atomic_json(&directory.status(), &snapshot)?;
    worker.adopt(&instance, &directory, &stale, None)?;
    assert_eq!(observed(&worker, instance.id)?, snapshot.observed);
    Ok(())
}

#[test]
fn test_group_cpu_reservation_requires_current_attempt_termination_proof() -> Result {
    let (_files, mut worker, _controller, mut instance, _snapshot) =
        uncreated_attempt(EgressPolicy::None)?;
    instance.worker = worker.journal.node_id()?;
    instance.job_group = Some(JobGroupId::new());
    instance.observed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
    };
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&instance), None)?,
        u64::from(instance.spec.resources.vcpus)
    );
    let mut record = WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: worker.boot,
        supervisor: None,
        observed: instance.observed.clone(),
        cleanup: CleanupState::Pending,
    };
    worker.journal.put(&record)?;
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&instance), None)?,
        u64::from(instance.spec.resources.vcpus)
    );
    record.cleanup = CleanupState::TerminationConfirmed;
    worker.journal.put(&record)?;
    assert_eq!(worker.reserved_cpus(slice::from_ref(&instance), None)?, 0);
    instance.job_group = None;
    assert_eq!(worker.reserved_cpus(slice::from_ref(&instance), None)?, 0);
    instance.job_group = Some(JobGroupId::new());
    instance.attempt = AttemptId::new();
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&instance), None)?,
        u64::from(instance.spec.resources.vcpus)
    );
    Ok(())
}

#[test]
fn test_not_started_snapshot_proves_no_vmm_was_created() -> Result {
    let (_files, mut worker, _controller, instance, snapshot) =
        uncreated_attempt(Default::default())?;
    worker.confirm_stopped(&instance, Some(&snapshot))?;
    Ok(())
}

#[test]
fn test_starting_without_a_child_identity_retains_uncertain_execution() -> Result {
    let (_files, mut worker, _controller, instance, mut snapshot) =
        uncreated_attempt(Default::default())?;
    snapshot.runtime = ProcessState::Starting;
    assert!(worker.confirm_stopped(&instance, Some(&snapshot)).is_err());
    Ok(())
}

#[test]
fn test_lost_supervisor_does_not_erase_a_confirmed_exit_from_the_worker_journal() -> Result {
    let (_files, mut worker, _controller, instance, mut snapshot) =
        uncreated_attempt(Default::default())?;
    snapshot.runtime = ProcessState::Running {
        process: snapshot.supervisor.process.clone(),
    };
    snapshot.observed = ObservedState::Stopped {
        outcome: Some(capsid_protocol::ExitOutcome::Code(7)),
    };
    capsid_host::atomic_json(&worker.root.attempt(instance.attempt).status(), &snapshot)?;
    worker
        .journal
        .observe_execution(instance.id, instance.attempt, snapshot.observed.clone())?;
    worker.reconcile()?;
    assert_eq!(
        worker
            .journal
            .get(instance.attempt)?
            .ok_or("missing worker record")?
            .observed,
        snapshot.observed
    );
    assert_eq!(observed(&worker, instance.id)?, snapshot.observed);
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
        worker.journal.put(&record)?;
        controller.request(&mut worker, instance.id, action)?;
        record.cleanup = CleanupState::Pending;
        worker.journal.put(&record)?;
        for supervisor_live in [true, false] {
            if !supervisor_live {
                process.0.kill()?;
                process.0.wait()?;
            }
            worker.reconcile()?;
            assert_eq!(
                worker
                    .journal
                    .get(instance.attempt)?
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
    let instance = controller.create(
        &mut worker,
        InstanceSpec {
            datasets: Vec::new(),
            tags: Default::default(),
            image_mib: 0,
            lifetime_ms: None,
            sleep_after_ms: None,
            standby: Standby::None,
            standby_every_ms: None,
            runtime: InstanceRuntime::Firecracker,
            workspaces: Vec::new(),
            private_network: None,
            secrets: Default::default(),
            ledgers: Default::default(),
            buckets: Default::default(),
            kms: Default::default(),
            ca: Default::default(),
            children: None,
            restart: Default::default(),
            auto_remove: false,
            mounts: Vec::new(),
            bundles: Vec::new(),
            egress: Default::default(),
            published_ports: Vec::new(),
            exposed_ports: Vec::new(),
            events: Default::default(),
            functions: Default::default(),
            durables: Default::default(),
            name: valid_name("cleanup"),
            image: image_id('0'),
            argv: vec!["/app/hello".to_owned()],
            environment: Default::default(),
            process: Default::default(),
            resources: Resources::default(),
            identity: Default::default(),
            placement: Default::default(),
            priority: Default::default(),
            preemptible: false,
        },
    )?;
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
    worker.journal.put(&record)?;
    controller.request(&mut worker, instance.id, OperationKind::Remove)?;
    record.cleanup = CleanupState::Pending;
    worker.journal.put(&record)?;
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
    worker.journal.put(&record)?;
    drop(worker);
    let mut reopened = testing::worker(&root)?;
    reopened.reconcile()?;
    assert_eq!(observed(&reopened, instance.id)?, ObservedState::Removed);
    assert!(!directory.exists());
    assert!(!private.exists());
    assert_eq!(fs::read_to_string(unrelated)?, "preserve");
    assert_eq!(
        reopened.journal.get(instance.attempt)?.map(|r| r.cleanup),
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
        id: Uuid::new_v4(),
        revision: NonZeroU64::MIN,
    });
    worker.journal.accept_execution(&Delivery {
        session: controller.session,
        command,
    })?;
    worker.reconcile()?;
    assert_eq!(observed(&worker, arrived)?, ObservedState::Removed);
    Ok(())
}
