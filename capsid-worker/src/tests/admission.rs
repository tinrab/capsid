use std::os::unix::fs::PermissionsExt;

use capsid_error::find;

use super::*;

#[test]
fn test_transient_admission_preserves_attempt_without_allocation_and_allows_cancellation() -> Result
{
    let (root, mut worker, spec, _) = admission_fixture()?;
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &root.path().controller_db(),
    )?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    worker.admission_mut().auxiliary = None;
    for _ in 0..3 {
        let current = store.find_instance(instance.id)?;
        worker.reconcile_one(&current, slice::from_ref(&current), &mut store)?;
        let pending = store.find_instance(instance.id)?;
        assert_eq!(pending.attempt, instance.attempt);
        assert_eq!(
            pending.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(PendingReason::ReservationsUnavailable),
            }
        );
        assert!(worker.journal.get(instance.attempt)?.is_none());
        assert!(!worker.root.attempt(instance.attempt).exists());
        assert!(worker.children.is_empty());
    }
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    let current = store.find_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current), &mut store)?;
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Stopped { outcome: None }
    );
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    let current = store.find_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current), &mut store)?;
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Removed
    );
    worker.admission_mut().auxiliary = Some(Reservations::default());
    let current = store.find_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current), &mut store)?;
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Removed
    );
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_permanent_admission_failure_is_not_hidden_by_capacity_pressure() -> Result {
    let (root, mut worker, spec, path) = admission_fixture()?;
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &root.path().controller_db(),
    )?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    manifest
        .as_object_mut()
        .ok_or("missing manifest object")?
        .insert(
            "guest_protocol_version".into(),
            (capsid_protocol::VERSION + 1).into(),
        );
    fs::write(path, serde_json::to_vec(&manifest)?)?;
    worker.admission_mut().auxiliary = None;
    worker.reconcile_one(&instance, slice::from_ref(&instance), &mut store)?;
    assert!(matches!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Failed {
            stage: StartupStage::Admission,
            ..
        }
    ));
    assert!(worker.journal.get(instance.attempt)?.is_none());
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_pending_diagnostics_change_without_rewinding_preparation_and_survive_reopen() -> Result {
    let (root, mut worker, mut spec, _) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(&path)?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::AuthorityUnavailable),
        },
    )?;
    worker.admission_mut().auxiliary = None;
    let current = store.find_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current), &mut store)?;
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    drop(store);
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(&path)?)?;
    let retained = store.find_instance(instance.id)?;
    assert_eq!(retained.attempt, instance.attempt);
    assert_eq!(
        retained.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    worker.admission_mut().auxiliary = Some(Reservations::default());
    worker.reconcile_one(&retained, slice::from_ref(&retained), &mut store)?;
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::SecretDeliveryUnavailable),
        }
    );
    assert!(
        !worker
            .root
            .attempt(instance.attempt)
            .launch_intent()
            .exists()
    );
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_startup_rejection_category_survives_operation_completion_and_controller_reopen() -> Result {
    let (root, _worker, spec, _) = admission_fixture()?;
    let path = root.path().join("classified.db");
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(&path)?)?;
    let creation = store.create_instance(NewInstance::new(RequestId::new(), spec))?;
    let instance = &creation.instance;
    let code = Category::PermissionDenied;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Failed {
            stage: StartupStage::Preparation,
            reason: "sanitized rejection".into(),
            code: Some(code),
        },
    )?;
    drop(store);
    let store = ControllerStore::open(&capsid_authority::Authority::isolated(&path)?)?;
    assert!(matches!(store.find_operation(creation.operation.id)?.state,
        OperationState::Failed { code: Some(retained), .. } if retained == code));
    let retained = store.find_instance(instance.id)?;
    assert!(matches!(capsid_model::job::known(&retained),
        Some(Outcome::Failed { code: Some(retained), .. }) if retained == code));
    assert!(matches!(store.attempts(instance.id)?[0].observed,
        ObservedState::Failed { code: Some(retained), .. } if retained == code));
    Ok(())
}

#[test]
fn test_unadmitted_local_intents_do_not_block_each_other_and_claims_survive_reopen() -> Result {
    let (root, mut worker, mut spec, _) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &root.path().controller_db(),
    )?)?;
    spec.name = valid_name("queued-first");
    let first = store
        .create_instance(NewInstance::new(RequestId::new(), spec.clone()))?
        .instance;
    spec.name = valid_name("queued-second");
    let second = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let queued = [first.clone(), second.clone()];
    assert_eq!(worker.reservations(&queued, None)?, Reservations::default());
    worker.admission_mut().auxiliary = Some(Reservations {
        memory_mib: host_memory()?.total_mib,
        disk_bytes: 0,
    });
    for instance in &queued {
        worker.reconcile_one(instance, &queued, &mut store)?;
        assert!(worker.journal.get(instance.attempt)?.is_none());
    }
    worker.admission_mut().auxiliary = Some(Reservations::default());
    worker.reconcile_one(&first, &queued, &mut store)?;
    let retained = store.find_instance(first.id)?;
    assert_eq!(retained.attempt, first.attempt);
    assert!(matches!(
        retained.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::SecretDeliveryUnavailable)
        }
    ));
    assert_eq!(
        worker.reservations(&queued, None)?.memory_mib,
        reserved_memory_mib(&first.spec)?
    );
    let state = worker.root.clone();
    drop(worker);
    let worker = crate::testing::worker(&state)?;
    assert_eq!(
        worker.reservations(&queued, None)?.memory_mib,
        reserved_memory_mib(&first.spec)?
    );
    assert!(worker.journal.get(second.attempt)?.is_none());
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_unallocated_admission_failure_releases_capacity_but_launch_evidence_stays_reserved()
-> Result {
    let (_root, mut worker, mut spec, metadata) = admission_fixture()?;
    spec.name = valid_name("invalid-readiness");
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&metadata)?)?;
    manifest.as_object_mut().ok_or("invalid manifest")?.insert(
        "guest_protocol_version".into(),
        (capsid_protocol::VERSION + 1).into(),
    );
    fs::write(metadata, serde_json::to_vec(&manifest)?)?;
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &worker.root.controller_db(),
    )?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    worker.reconcile_one(&instance, slice::from_ref(&instance), &mut store)?;
    let failed = store.find_instance(instance.id)?;
    assert!(matches!(
        failed.observed,
        ObservedState::Failed {
            stage: StartupStage::Admission,
            ..
        }
    ));
    assert!(worker.journal.get(failed.attempt)?.is_none());
    assert_eq!(
        worker.reservations(slice::from_ref(&failed), None)?,
        Reservations::default()
    );
    assert_eq!(worker.reserved_cpus(slice::from_ref(&failed), None)?, 0);
    let directory = worker.root.attempt(failed.attempt);
    capsid_host::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "uncertain process creation")?;
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&failed), None)?,
        u64::from(failed.spec.resources.vcpus)
    );
    assert_eq!(
        worker
            .reservations(slice::from_ref(&failed), None)?
            .memory_mib,
        reserved_memory_mib(&failed.spec)?
    );
    Ok(())
}

#[test]
fn test_local_cpu_claims_block_new_starts_until_confirmed_termination() -> Result {
    let (_root, mut worker, mut spec, _) = admission_fixture()?;
    spec.name = valid_name("cpu-candidate");
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &worker.root.controller_db(),
    )?)?;
    let candidate = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let count = thread::available_parallelism()?.get() / 32 + 1;
    let mut all = vec![candidate.clone()];
    for _ in 0..count {
        let mut owner = candidate.clone();
        owner.id = InstanceId::new();
        owner.attempt = AttemptId::new();
        owner.spec.resources.vcpus = 32;
        all.push(owner);
    }
    worker.admit(&candidate, &all)?;
    for owner in &all[1..] {
        worker.reserve_attempt(owner)?;
    }
    let error = worker
        .admit(&candidate, &all)
        .err()
        .ok_or("local CPU overcommit admitted")?;
    assert_eq!(
        find::<PendingReason>(&error).copied(),
        Some(PendingReason::CpuCapacity)
    );
    for owner in &mut all[1..] {
        owner.observed = ObservedState::Stopped { outcome: None };
    }
    assert!(
        worker.admit(&candidate, &all).is_err(),
        "an observation released an unproven execution"
    );
    for owner in &all[1..] {
        let mut record = worker
            .journal
            .get(owner.attempt)?
            .ok_or("missing resource claim")?;
        record.cleanup = CleanupState::TerminationConfirmed;
        worker.journal.put(&record)?;
        assert!(
            worker.reserve_attempt(owner).is_err(),
            "terminated claim resurrected"
        );
    }
    worker.admit(&candidate, &all)?;
    Ok(())
}

#[test]
fn test_worker_capacity_refusals_are_retryable() -> Result {
    let (_root, mut worker, mut spec, _) = admission_fixture()?;
    worker.admission_mut().auxiliary = None;
    let error = worker
        .admit_capacity(0, Reservations::default(), 0)
        .err()
        .ok_or("unknown reservations admitted")?;
    assert_eq!(
        find::<PendingReason>(&error).copied(),
        Some(PendingReason::ReservationsUnavailable)
    );
    assert_eq!(
        worker
            .admit_capacity(0, Reservations::default(), 0)
            .err()
            .map(|e| e.category()),
        Some(Category::Busy)
    );
    worker.admission_mut().auxiliary = Some(Reservations::default());
    let full = Reservations {
        memory_mib: host_memory()?.total_mib + 1,
        disk_bytes: 0,
    };
    let error = worker
        .admit_capacity(0, full, 0)
        .err()
        .ok_or("memory overcommit admitted")?;
    assert_eq!(
        find::<PendingReason>(&error).copied(),
        Some(PendingReason::MemoryCapacity)
    );
    assert_eq!(
        worker
            .admit_capacity(0, full, 0)
            .err()
            .map(|e| e.category()),
        Some(Category::Busy)
    );
    assert_eq!(
        worker
            .admit_capacity(0, Reservations::default(), u64::MAX)
            .err()
            .map(|e| e.category()),
        Some(Category::Busy)
    );
    let error = worker
        .admit_capacity(0, Reservations::default(), u64::MAX)
        .err()
        .ok_or("disk overcommit admitted")?;
    assert_eq!(
        find::<PendingReason>(&error).copied(),
        Some(PendingReason::DiskCapacity)
    );
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &worker.root.controller_db(),
    )?)?;
    spec.name = valid_name("capacity");
    let mut instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    instance.worker = Some(worker.journal.node_id()?);
    instance.spec.resources.vcpus = 32;
    let count = thread::available_parallelism()?.get() / 32 + 1;
    let all: Vec<_> = (0..count)
        .map(|_| {
            let mut allocation = instance.clone();
            allocation.id = InstanceId::new();
            allocation.attempt = AttemptId::new();
            allocation
        })
        .collect();
    for allocation in &all {
        worker.reserve_attempt(allocation)?;
    }
    assert_eq!(
        worker.admit(&instance, &all).err().map(|e| e.category()),
        Some(Category::Busy)
    );
    let error = worker
        .admit(&instance, &all)
        .err()
        .ok_or("CPU overcommit admitted")?;
    assert_eq!(
        find::<PendingReason>(&error).copied(),
        Some(PendingReason::CpuCapacity)
    );
    Ok(())
}

#[test]
fn test_peer_profile_admission_is_atomic_with_local_promises_and_survives_reopen() -> Result {
    use std::collections::BTreeSet;
    let (_root, mut worker, _spec, _path) = admission_fixture()?;
    let store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &worker.root.controller_db(),
    )?)?;
    let all = store.list_instances()?;
    let mut full = all.clone();
    let total = host_memory()?.total_mib;
    full[0].spec.resources.memory_mib = u32::try_from(total.saturating_sub(640))?;
    let mut config = capsid_p2p::Config {
        network: "controller-memory".into(),
        listen: vec!["/ip4/127.0.0.1/tcp/0".parse()?],
        advertise: vec![],
        peers: vec![],
        protocols: BTreeSet::new(),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: capsid_p2p::Limits::default(),
    };
    assert_eq!(
        worker
            .configure_peer_profile(&config, &full)
            .err()
            .map(|error| error.category()),
        Some(Category::Busy)
    );
    assert_eq!(worker.admission.peer_network, None);
    assert!(!worker.root.peer_directory().exists());
    worker.configure_peer_profile(&config, &all)?;
    let expected = capsid_membership::p2p::normalize_peer_profile(&config)?.memory_reservation()?;
    let retained = fs::read(worker.root.peer_config())?;
    worker.configure_peer_profile(&config, &all)?;
    config.limits.connections += 1;
    assert!(worker.configure_peer_profile(&config, &all).is_err());
    assert_eq!(worker.admission.peer_network, Some(expected));
    assert_eq!(fs::read(worker.root.peer_config())?, retained);
    let root = worker.root.clone();
    drop(worker);
    let reopened = crate::testing::worker(&root)?;
    assert_eq!(reopened.inspect_node()?.peer_network, Some(expected));
    assert_eq!(
        reopened
            .auxiliary()
            .ok_or("missing shared reservations")?
            .memory_mib,
        expected.memory_mib
    );
    Ok(())
}

#[test]
fn test_peer_networking_is_charged_to_local_admission_and_reported_as_a_host_reservation() -> Result
{
    let (_root, mut worker, _spec, _path) = admission_fixture()?;
    let total = host_memory()?.total_mib;
    let full = Reservations {
        memory_mib: total.saturating_sub(512),
        disk_bytes: 0,
    };
    worker.admit_capacity(0, full, 0)?;
    let reservation = capsid_p2p::MemoryReservation {
        version: capsid_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    };
    worker.reserve_peer_network(Some(reservation))?;
    assert!(worker.admit_capacity(0, full, 0).is_err());
    assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
    assert_eq!(
        worker.auxiliary().ok_or("missing reservation")?.memory_mib,
        64
    );
    let invalid = capsid_p2p::MemoryReservation {
        version: 0,
        ..reservation
    };
    assert!(worker.reserve_peer_network(Some(invalid)).is_err());
    assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
    worker.reserve_peer_network(None)?;
    worker.admit_capacity(0, full, 0)?;
    assert_eq!(worker.inspect_node()?.peer_network, None);
    Ok(())
}

#[test]
fn test_unavailable_key_preserves_preparation_attempt_and_allows_stop_without_spawning() -> Result {
    let (root, mut worker, mut spec, _path) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &root.path().controller_db(),
    )?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    worker.reconcile_one(&instance, slice::from_ref(&instance), &mut store)?;
    let pending = store.find_instance(instance.id)?;
    assert!(matches!(
        pending.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::SecretDeliveryUnavailable),
        }
    ));
    assert_eq!(pending.attempt, instance.attempt);
    assert!(
        !worker
            .root
            .attempt(instance.attempt)
            .launch_intent()
            .exists()
    );
    assert!(worker.children.is_empty());
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    let stopped = store.find_instance(instance.id)?;
    worker.reconcile_one(&stopped, slice::from_ref(&stopped), &mut store)?;
    assert!(matches!(
        store.find_instance(instance.id)?.observed,
        ObservedState::Stopped { .. }
    ));
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_stopped_unclaimed_secret_attempt_can_bootstrap_cleanup_without_a_key() -> Result {
    let (root, mut worker, mut spec, _path) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&capsid_authority::Authority::isolated(
        &root.path().controller_db(),
    )?)?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    let instance = store.find_instance(instance.id)?;
    // The stub records that cleanup process creation was reached. Resolving
    // this unconfigured secret first would fail before any child was spawned.
    worker.drivers.executable = root.path().join("cleanup-probe");
    fs::write(&worker.drivers.executable, "#!/bin/sh\nexit 0\n")?;
    fs::set_permissions(
        &worker.drivers.executable,
        fs::Permissions::from_mode(0o700),
    )?;
    worker.retry_bootstrap(&instance, &store)?;
    assert_eq!(worker.children.len(), 1);
    assert!(worker.children[0].wait()?.success());
    Ok(())
}

fn admission_fixture() -> Result<(tempfile::TempDir, Worker, InstanceSpec, PathBuf)> {
    let (root, worker, instance, _) = uncreated_attempt(EgressPolicy::None)?;
    let mut spec = instance.spec;
    spec.image = capsid_store::testing::image_id('a');
    spec.process.readiness = Some(serde_json::from_value(serde_json::json!({
        "kind":"http", "port":8080, "path":"/ready", "interval_ms":100,
        "timeout_ms":100, "success_threshold":1, "failure_threshold":1
    }))?);
    let path = worker.root.image(&spec.image).manifest();
    fs::create_dir_all(path.parent().ok_or("missing manifest directory")?)?;
    fs::write(
        &path,
        image::test_manifest(
            "unopened.ext4",
            &capsid_store::testing::image_id('0'),
            1,
            "/app",
        ),
    )?;
    Ok((root, worker, spec, path))
}

#[test]
fn test_readiness_admission_reads_only_metadata_while_boot_loader_still_rejects_missing_artifacts()
-> Result {
    let (_root, worker, spec, path) = admission_fixture()?;
    worker.validate(&spec)?;
    assert!(matches!(
        image::PreparedImage::load(&path),
        Err(capsid_error::ImageError::Artifact(
            capsid_vmm::ArtifactError::Io { .. }
        ))
    ));
    Ok(())
}
