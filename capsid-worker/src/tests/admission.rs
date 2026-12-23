use capsid_artifact::testing::manifest;
use capsid_core::files;
use capsid_store::testing::image_id;

use super::*;

#[test]
fn test_transient_admission_preserves_attempt_without_allocation_and_allows_cancellation() -> Result
{
    let (_root, mut worker, mut controller, spec, _) = admission_fixture()?;
    let instance = controller.create(&mut worker, spec)?;
    worker.reserve_management(None);
    for _ in 0..3 {
        let current = worker.journal.find_execution_instance(instance.id)?;
        worker.reconcile_one(&current, slice::from_ref(&current))?;
        let pending = worker.journal.find_execution_instance(instance.id)?;
        assert_eq!(pending.attempt, instance.attempt);
        assert_eq!(
            pending.observed,
            ObservedState::Pending {
                stage: StartupStage::Admission,
                reason: Some(PendingReason::ReservationsUnavailable),
            }
        );
        assert!(worker.journal.get_attempt(instance.attempt)?.is_none());
        assert!(!worker.root.attempt(instance.attempt).exists());
        assert!(worker.children.is_empty());
    }
    controller.request(&mut worker, instance.id, OperationKind::Stop)?;
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(
        observed(&worker, instance.id)?,
        ObservedState::Stopped { outcome: None }
    );
    controller.request(&mut worker, instance.id, OperationKind::Remove)?;
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(observed(&worker, instance.id)?, ObservedState::Removed);
    worker.reserve_management(Some(Reservations::default()));
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(observed(&worker, instance.id)?, ObservedState::Removed);
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_permanent_admission_failure_is_not_hidden_by_capacity_pressure() -> Result {
    let (_root, mut worker, mut controller, spec, path) = admission_fixture()?;
    let instance = controller.create(&mut worker, spec)?;
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    manifest
        .as_object_mut()
        .ok_or("missing manifest object")?
        .insert(
            "guest_protocol_version".into(),
            (capsid_protocol::VERSION + 1).into(),
        );
    fs::write(path, serde_json::to_vec(&manifest)?)?;
    worker.reserve_management(None);
    worker.reconcile_one(&instance, slice::from_ref(&instance))?;
    assert!(matches!(
        observed(&worker, instance.id)?,
        ObservedState::Failed {
            stage: StartupStage::Admission,
            ..
        }
    ));
    assert!(worker.journal.get_attempt(instance.attempt)?.is_none());
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_pending_diagnostics_change_without_rewinding_preparation_and_survive_reopen() -> Result {
    let (_root, mut worker, mut controller, spec, _) = admission_fixture()?;
    let instance = controller.create(&mut worker, spec)?;
    worker.journal.observe_execution(
        instance.id,
        instance.attempt,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::AuthorityUnavailable),
        },
    )?;
    worker.reserve_management(None);
    let current = worker.journal.find_execution_instance(instance.id)?;
    worker.reconcile_one(&current, slice::from_ref(&current))?;
    assert_eq!(
        observed(&worker, instance.id)?,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    let state = worker.root.clone();
    drop(worker);
    let worker = testing::worker(&state)?;
    let retained = worker.journal.find_execution_instance(instance.id)?;
    assert_eq!(retained.attempt, instance.attempt);
    assert_eq!(
        retained.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    Ok(())
}

#[test]
fn test_unadmitted_intents_do_not_block_each_other_and_claims_survive_reopen() -> Result {
    let (_root, mut worker, mut controller, mut spec, _) = admission_fixture()?;
    spec.name = valid_name("queued-first");
    let first = controller.create(&mut worker, spec.clone())?;
    spec.name = valid_name("queued-second");
    let second = controller.create(&mut worker, spec)?;
    let queued = [first.clone(), second.clone()];
    assert_eq!(worker.reservations(&queued, None)?, Reservations::default());
    worker.reserve_management(Some(Reservations {
        memory_mib: meminfo()?.total_mib,
        disk_bytes: 0,
    }));
    for instance in &queued {
        worker.reconcile_one(instance, &queued)?;
        assert!(worker.journal.get_attempt(instance.attempt)?.is_none());
    }
    worker.reserve_management(Some(Reservations::default()));
    worker.reconcile_one(&first, &queued)?;
    let retained = worker.journal.find_execution_instance(first.id)?;
    assert_eq!(retained.attempt, first.attempt);
    // The fixture has no supervisor to spawn, so the admitted launch is left
    // uncertain, still holding its claim.
    assert!(
        matches!(retained.observed, ObservedState::Unknown { .. }),
        "{:?}",
        retained.observed
    );
    assert_eq!(
        worker.reservations(&queued, None)?.memory_mib,
        reserved_memory_mib(&first.spec)?
    );
    let state = worker.root.clone();
    drop(worker);
    let worker = testing::worker(&state)?;
    assert_eq!(
        worker.reservations(&queued, None)?.memory_mib,
        reserved_memory_mib(&first.spec)?
    );
    assert!(worker.journal.get_attempt(second.attempt)?.is_none());
    Ok(())
}

#[test]
fn test_unallocated_admission_failure_releases_capacity_but_launch_evidence_stays_reserved()
-> Result {
    let (_root, mut worker, mut controller, mut spec, metadata) = admission_fixture()?;
    spec.name = valid_name("invalid-readiness");
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&metadata)?)?;
    manifest.as_object_mut().ok_or("invalid manifest")?.insert(
        "guest_protocol_version".into(),
        (capsid_protocol::VERSION + 1).into(),
    );
    fs::write(metadata, serde_json::to_vec(&manifest)?)?;
    let instance = controller.create(&mut worker, spec)?;
    worker.reconcile_one(&instance, slice::from_ref(&instance))?;
    let failed = worker.journal.find_execution_instance(instance.id)?;
    assert!(matches!(
        failed.observed,
        ObservedState::Failed {
            stage: StartupStage::Admission,
            ..
        }
    ));
    assert!(worker.journal.get_attempt(failed.attempt)?.is_none());
    assert_eq!(
        worker.reservations(slice::from_ref(&failed), None)?,
        Reservations::default()
    );
    assert_eq!(worker.reserved_cpus(slice::from_ref(&failed), None)?, 0);
    let directory = worker.root.attempt(failed.attempt);
    files::private_directory(&directory)?;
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
fn test_cpu_claims_block_new_starts_until_confirmed_termination() -> Result {
    let (_root, mut worker, mut controller, mut spec, _) = admission_fixture()?;
    spec.name = valid_name("cpu-candidate");
    let candidate = controller.create(&mut worker, spec)?;
    let count = worker.vcpus()? / 32 + 1;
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
        .ok_or("CPU shortage admitted")?;
    assert_eq!(error.pending(), Some(PendingReason::CpuCapacity));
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
            .get_attempt(owner.attempt)?
            .ok_or("missing resource claim")?;
        record.cleanup = CleanupState::TerminationConfirmed;
        worker.journal.put_attempt(&record, UnixMillis::now())?;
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
    let (_root, mut worker, mut controller, mut spec, _) = admission_fixture()?;
    worker.reserve_management(None);
    let error = worker
        .admit_capacity(0, Reservations::default(), 0)
        .err()
        .ok_or("unknown reservations admitted")?;
    assert_eq!(
        error.pending(),
        Some(PendingReason::ReservationsUnavailable)
    );
    assert_eq!(
        worker
            .admit_capacity(0, Reservations::default(), 0)
            .err()
            .map(|e| e.category()),
        Some(Category::Busy)
    );
    worker.reserve_management(Some(Reservations::default()));
    let full = Reservations {
        memory_mib: meminfo()?.total_mib + 1,
        disk_bytes: 0,
    };
    let error = worker
        .admit_capacity(0, full, 0)
        .err()
        .ok_or("memory overcommit admitted")?;
    assert_eq!(error.pending(), Some(PendingReason::MemoryCapacity));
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
    assert_eq!(error.pending(), Some(PendingReason::DiskCapacity));
    spec.name = valid_name("capacity");
    let mut instance = controller.create(&mut worker, spec)?;
    instance.spec.resources.vcpus = 32;
    let count = worker.vcpus()? / 32 + 1;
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
        .ok_or("CPU shortage admitted")?;
    assert_eq!(error.pending(), Some(PendingReason::CpuCapacity));
    Ok(())
}

#[test]
fn test_peer_networking_is_charged_to_admission_and_reported() -> Result {
    let (_root, worker, _controller, _spec, _path) = admission_fixture()?;
    let full = Reservations {
        memory_mib: meminfo()?.total_mib.saturating_sub(512),
        disk_bytes: 0,
    };
    worker.admit_capacity(0, full, 0)?;
    let reservation = capsid_p2p::MemoryReservation {
        version: capsid_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    };
    worker.budget.reserve_peer_network(Some(reservation))?;
    assert!(worker.admit_capacity(0, full, 0).is_err());
    assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
    let invalid = capsid_p2p::MemoryReservation {
        version: 0,
        ..reservation
    };
    assert!(worker.budget.reserve_peer_network(Some(invalid)).is_err());
    assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
    worker.budget.reserve_peer_network(None)?;
    worker.admit_capacity(0, full, 0)?;
    assert_eq!(worker.inspect_node()?.peer_network, None);
    Ok(())
}

#[test]
fn test_a_worker_admits_beside_what_the_controller_on_its_host_holds() -> Result {
    let (_root, worker, _controller, _spec, _path) = admission_fixture()?;
    let held = Reservations {
        memory_mib: meminfo()?.total_mib,
        disk_bytes: 0,
    };
    worker.admit_capacity(1, Reservations::default(), 0)?;
    for (share, reason) in [
        (Some(held), PendingReason::MemoryCapacity),
        (None, PendingReason::ReservationsUnavailable),
    ] {
        worker.budget.set(Share::Controller, share);
        assert_eq!(
            worker
                .admit_capacity(1, Reservations::default(), 0)
                .err()
                .and_then(|error| error.pending()),
            Some(reason)
        );
    }
    worker
        .budget
        .set(Share::Controller, Some(Reservations::default()));
    worker.admit_capacity(1, Reservations::default(), 0)?;
    Ok(())
}

fn admission_fixture() -> Result<(tempfile::TempDir, Worker, Controller, InstanceSpec, PathBuf)> {
    let (root, worker, controller, instance, _) = uncreated_attempt(EgressPolicy::None)?;
    let mut spec = instance.spec;
    spec.name = valid_name("admitted");
    spec.image = image_id('a');
    spec.process.readiness = Some(serde_json::from_value(serde_json::json!({
        "kind":"http", "port":8080, "path":"/ready", "interval_ms":100,
        "timeout_ms":100, "success_threshold":1, "failure_threshold":1
    }))?);
    let path = worker.root.image(&spec.image).manifest();
    fs::create_dir_all(path.parent().ok_or("missing manifest directory")?)?;
    fs::write(&path, manifest("unopened.ext4", &image_id('0'), 1, "/app")?)?;
    Ok((root, worker, controller, spec, path))
}

#[test]
fn test_readiness_admission_reads_only_metadata_while_boot_loader_still_rejects_missing_artifacts()
-> Result {
    let (_root, worker, _controller, spec, path) = admission_fixture()?;
    worker.validate(&spec, &[])?;
    assert!(matches!(
        image::PreparedImage::load(&path),
        Err(capsid_error::ImageError::Artifact(
            capsid_runtime::ArtifactError::Io { .. }
        ))
    ));
    Ok(())
}
