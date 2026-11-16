use std::{error::Error, num::NonZeroU64, process::Command, slice, thread, time::Duration};

use super::*;
use crate::{
    admission, cluster,
    domain::{
        DesiredState, EgressPolicy, InstanceId, InstanceSpec, JobGroupId, NetworkId, ObservedState,
        OperationState, Runtime as InstanceRuntime, SecretReference, StartupStage,
        private_network::Attachment,
    },
    error::Category,
    host::StateLayout,
    image,
    job::{self, Outcome},
    recovery,
    runtime::Firecracker,
    store::NewInstance,
    supervisor,
    supervisor::{ProcessState, Snapshot},
    versions,
    worker::{CleanupState, WorkerConfig, WorkerRecord},
};

#[test]
fn test_transient_admission_preserves_attempt_without_allocation_and_allows_cancellation()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, spec, _) = admission_fixture()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    worker.reserve_auxiliary(None);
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
    worker.reserve_auxiliary(Some(Reservations::default()));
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
fn test_permanent_admission_failure_is_not_hidden_by_capacity_pressure()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, spec, path) = admission_fixture()?;
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&path)?)?;
    manifest
        .as_object_mut()
        .ok_or("missing manifest object")?
        .insert(
            "guest_protocol_version".into(),
            (cell_protocol::VERSION + 1).into(),
        );
    fs::write(path, serde_json::to_vec(&manifest)?)?;
    worker.reserve_auxiliary(None);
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
fn test_pending_diagnostics_change_without_rewinding_preparation_and_survive_reopen()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, mut spec, _) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let path = root.path().controller_db();
    let mut store = ControllerStore::open(&path)?;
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
    worker.reserve_auxiliary(None);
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
    let mut store = ControllerStore::open(&path)?;
    let retained = store.find_instance(instance.id)?;
    assert_eq!(retained.attempt, instance.attempt);
    assert_eq!(
        retained.observed,
        ObservedState::Pending {
            stage: StartupStage::Preparation,
            reason: Some(PendingReason::ReservationsUnavailable),
        }
    );
    worker.reserve_auxiliary(Some(Reservations::default()));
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
fn test_startup_rejection_category_survives_operation_completion_and_controller_reopen()
-> Result<(), Box<dyn Error>> {
    let (root, _worker, spec, _) = admission_fixture()?;
    let path = root.path().join("classified.db");
    let mut store = ControllerStore::open(&path)?;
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
    let store = ControllerStore::open(&path)?;
    assert!(matches!(store.find_operation(creation.operation.id)?.state,
        OperationState::Failed { code: Some(retained), .. } if retained == code));
    let retained = store.find_instance(instance.id)?;
    assert!(matches!(job::known(&retained),
        Some(Outcome::Failed { code: Some(retained), .. }) if retained == code));
    assert!(matches!(store.attempts(instance.id)?[0].observed,
        ObservedState::Failed { code: Some(retained), .. } if retained == code));
    Ok(())
}

#[test]
fn test_unadmitted_local_intents_do_not_block_each_other_and_claims_survive_reopen()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, mut spec, _) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    spec.name = "queued-first".into();
    let first = store
        .create_instance(NewInstance::new(RequestId::new(), spec.clone()))?
        .instance;
    spec.name = "queued-second".into();
    let second = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    let queued = [first.clone(), second.clone()];
    assert_eq!(worker.reservations(&queued, None)?, Reservations::default());
    worker.reserve_auxiliary(Some(Reservations {
        memory_mib: admission::host_memory()?.total_mib,
        disk_bytes: 0,
    }));
    for instance in &queued {
        worker.reconcile_one(instance, &queued, &mut store)?;
        assert!(worker.journal.get(instance.attempt)?.is_none());
    }
    worker.reserve_auxiliary(Some(Reservations::default()));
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
        admission::reserved_memory_mib(&first.spec)?
    );
    let paths = worker.paths.clone();
    let state = worker.root.clone();
    drop(worker);
    let worker = Worker::open(WorkerConfig::new(
        state,
        RuntimeMode::DiagnosticUnjailed,
        paths,
    ))?;
    assert_eq!(
        worker.reservations(&queued, None)?.memory_mib,
        admission::reserved_memory_mib(&first.spec)?
    );
    assert!(worker.journal.get(second.attempt)?.is_none());
    assert!(worker.children.is_empty());
    Ok(())
}

#[test]
fn test_unallocated_admission_failure_releases_capacity_but_launch_evidence_stays_reserved()
-> Result<(), Box<dyn Error>> {
    let (_root, mut worker, mut spec, metadata) = admission_fixture()?;
    spec.name = "invalid-readiness".into();
    let mut manifest: serde_json::Value = serde_json::from_slice(&fs::read(&metadata)?)?;
    manifest.as_object_mut().ok_or("invalid manifest")?.insert(
        "guest_protocol_version".into(),
        (cell_protocol::VERSION + 1).into(),
    );
    fs::write(metadata, serde_json::to_vec(&manifest)?)?;
    let mut store = ControllerStore::open(&worker.root.controller_db())?;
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
    host::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "uncertain process creation")?;
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&failed), None)?,
        u64::from(failed.spec.resources.vcpus)
    );
    assert_eq!(
        worker
            .reservations(slice::from_ref(&failed), None)?
            .memory_mib,
        admission::reserved_memory_mib(&failed.spec)?
    );
    Ok(())
}

#[test]
fn test_local_cpu_claims_block_new_starts_until_confirmed_termination() -> Result<(), Box<dyn Error>>
{
    let (_root, mut worker, mut spec, _) = admission_fixture()?;
    spec.name = "cpu-candidate".into();
    let mut store = ControllerStore::open(&worker.root.controller_db())?;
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
        PendingReason::find(&error),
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
fn test_worker_capacity_refusals_are_retryable() -> Result<(), Box<dyn Error>> {
    let (_root, mut worker, mut spec, _) = admission_fixture()?;
    worker.reserve_auxiliary(None);
    let error = worker
        .admit_capacity(0, Reservations::default(), 0)
        .err()
        .ok_or("unknown reservations admitted")?;
    assert_eq!(
        PendingReason::find(&error),
        Some(PendingReason::ReservationsUnavailable)
    );
    assert_eq!(
        worker
            .admit_capacity(0, Reservations::default(), 0)
            .err()
            .map(|e| e.category()),
        Some(Category::Busy)
    );
    worker.reserve_auxiliary(Some(Reservations::default()));
    let full = Reservations {
        memory_mib: admission::host_memory()?.total_mib + 1,
        disk_bytes: 0,
    };
    let error = worker
        .admit_capacity(0, full, 0)
        .err()
        .ok_or("memory overcommit admitted")?;
    assert_eq!(
        PendingReason::find(&error),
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
        PendingReason::find(&error),
        Some(PendingReason::DiskCapacity)
    );
    let mut store = ControllerStore::open(&worker.root.controller_db())?;
    spec.name = "capacity".into();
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
        PendingReason::find(&error),
        Some(PendingReason::CpuCapacity)
    );
    Ok(())
}

#[test]
fn test_peer_profile_admission_is_atomic_with_local_promises_and_survives_reopen()
-> Result<(), Box<dyn Error>> {
    use std::collections::BTreeSet;
    let (_root, mut worker, _spec, _path) = admission_fixture()?;
    let store = ControllerStore::open(&worker.root.controller_db())?;
    let all = store.list_instances()?;
    let mut full = all.clone();
    let total = admission::host_memory()?.total_mib;
    full[0].spec.resources.memory_mib = u32::try_from(total.saturating_sub(640))?;
    let mut config = cell_p2p::Config {
        network: "controller-memory".into(),
        listen: vec!["/ip4/127.0.0.1/tcp/0".parse()?],
        advertise: vec![],
        peers: vec![],
        protocols: BTreeSet::new(),
        management: None,
        topics: BTreeSet::new(),
        relays: vec![],
        relay_server: None,
        limits: cell_p2p::Limits::default(),
    };
    assert_eq!(
        worker
            .configure_peer_profile(&config, &full)
            .err()
            .map(|error| error.category()),
        Some(Category::Busy)
    );
    assert_eq!(worker.peer_network, None);
    assert!(!worker.root.join("peer").exists());
    worker.configure_peer_profile(&config, &all)?;
    let expected = cluster::normalize_peer_profile(&config)?.memory_reservation()?;
    let retained = fs::read(worker.root.join("peer/config.json"))?;
    worker.configure_peer_profile(&config, &all)?;
    config.limits.connections += 1;
    assert!(worker.configure_peer_profile(&config, &all).is_err());
    assert_eq!(worker.peer_network, Some(expected));
    assert_eq!(fs::read(worker.root.join("peer/config.json"))?, retained);
    let root = worker.root.clone();
    let paths = worker.paths.clone();
    drop(worker);
    let reopened = Worker::open(WorkerConfig::new(
        root,
        RuntimeMode::DiagnosticUnjailed,
        paths,
    ))?;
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
fn test_peer_networking_is_charged_to_local_admission_and_reported_as_a_host_reservation()
-> Result<(), Box<dyn Error>> {
    let (_root, mut worker, _spec, _path) = admission_fixture()?;
    let total = admission::host_memory()?.total_mib;
    let full = Reservations {
        memory_mib: total.saturating_sub(512),
        disk_bytes: 0,
    };
    worker.admit_capacity(0, full, 0)?;
    let reservation = cell_p2p::MemoryReservation {
        version: cell_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    };
    worker.reserve_peer_network(Some(reservation))?;
    assert!(worker.admit_capacity(0, full, 0).is_err());
    assert_eq!(worker.inspect_node()?.peer_network, Some(reservation));
    assert_eq!(
        worker.auxiliary().ok_or("missing reservation")?.memory_mib,
        64
    );
    let invalid = cell_p2p::MemoryReservation {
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
fn test_unavailable_key_preserves_preparation_attempt_and_allows_stop_without_spawning()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, mut spec, _path) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&root.path().controller_db())?;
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
fn test_stopped_unclaimed_secret_attempt_can_bootstrap_cleanup_without_a_key()
-> Result<(), Box<dyn Error>> {
    let (root, mut worker, mut spec, _path) = admission_fixture()?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: NonZeroU64::MIN,
        },
    );
    let mut store = ControllerStore::open(&root.path().controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    let instance = store.find_instance(instance.id)?;
    // The stub records that cleanup process creation was reached. Resolving
    // this unconfigured secret first would fail before any child was spawned.
    use std::os::unix::fs::PermissionsExt;
    worker.paths.cell = root.path().join("cleanup-probe");
    fs::write(&worker.paths.cell, "#!/bin/sh\nexit 0\n")?;
    fs::set_permissions(&worker.paths.cell, fs::Permissions::from_mode(0o700))?;
    worker.retry_bootstrap(&instance, &store)?;
    assert_eq!(worker.children.len(), 1);
    assert!(worker.children[0].wait()?.success());
    Ok(())
}

use crate::domain::{OperationKind, ProcessIdentity, RequestId, Resources};

fn admission_fixture() -> Result<(tempfile::TempDir, Worker, InstanceSpec, PathBuf), Box<dyn Error>>
{
    let (root, worker, instance, _) = uncreated_attempt(EgressPolicy::None)?;
    let mut spec = instance.spec;
    spec.image = "a".repeat(64);
    spec.process.readiness = Some(serde_json::from_value(serde_json::json!({
        "kind":"http", "port":8080, "path":"/ready", "interval_ms":100,
        "timeout_ms":100, "success_threshold":1, "failure_threshold":1
    }))?);
    let path = worker
        .root
        .join("images")
        .join(&spec.image)
        .join("prepared.json");
    fs::create_dir_all(path.parent().ok_or("missing manifest directory")?)?;
    fs::write(
        &path,
        image::test_manifest("unopened.ext4", &"0".repeat(64), 1, "/app"),
    )?;
    Ok((root, worker, spec, path))
}

#[test]
fn test_readiness_admission_reads_only_metadata_while_boot_loader_still_rejects_missing_artifacts()
-> Result<(), Box<dyn Error>> {
    let (_root, worker, spec, path) = admission_fixture()?;
    worker.validate(&spec)?;
    assert!(matches!(
        image::PreparedImage::load(&path),
        Err(image::ImageError::Io { .. })
    ));
    Ok(())
}

struct TestProcess(Child);

impl Drop for TestProcess {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn uncreated_attempt(
    egress: EgressPolicy,
) -> Result<(tempfile::TempDir, Worker, Instance, Snapshot), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    let worker = Worker::open(WorkerConfig::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        DriverPaths {
            cell: "/unused/cell".into(),
            firecracker: Some(Firecracker {
                firecracker: "/unused/firecracker".into(),
                jailer: "/unused/jailer".into(),
            }),
            docker: None,
        },
    ))?;
    let mut store = ControllerStore::open(&root.controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            InstanceSpec {
                isolation: Default::default(),
                runtime: InstanceRuntime::Firecracker,
                workspaces: Vec::new(),
                private_network: None,
                secret_environment: Default::default(),
                ledgers: Default::default(),
                children: None,
                restart: Default::default(),
                auto_remove: false,
                mounts: Vec::new(),
                egress,
                published_ports: Vec::new(),
                name: "pre-spawn".into(),
                image: "unused".into(),
                argv: vec!["/app".into()],
                environment: Default::default(),
                process: Default::default(),
                resources: Default::default(),
            },
        ))?
        .instance;
    let directory = root.attempt(instance.attempt);
    host::private_directory(&directory)?;
    fs::write(directory.launch_intent(), "supervisor was requested")?;
    let snapshot = Snapshot {
        schema_version: versions::STATE,
        attempt: instance.attempt,
        host_boot_id: worker.boot.clone(),
        supervisor: ProcessIdentity {
            pid: std::process::id(),
            start_ticks: 0,
        },
        runtime: ProcessState::NotStarted,
        disk_claims: supervisor::DiskClaimState::Unclaimed,
        observed: ObservedState::Pending {
            stage: StartupStage::Boot,
            reason: None,
        },
    };
    Ok((temporary, worker, instance, snapshot))
}

#[test]
fn test_network_memory_is_reserved_until_termination_proof_and_stays_released()
-> Result<(), Box<dyn Error>> {
    let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(EgressPolicy::Public)?;
    let mut isolated_spec = instance.spec.clone();
    isolated_spec.egress = EgressPolicy::None;
    let isolated = admission::reserved_memory_mib(&isolated_spec)?;
    let public = admission::reserved_memory_mib(&instance.spec)?;
    assert_eq!(public - isolated, 768);
    let mut private = isolated_spec.clone();
    private.private_network = Some(Attachment {
        network: NetworkId::new(),
        provide: vec![],
        allow: vec![],
    });
    assert_eq!(admission::reserved_memory_mib(&private)? - isolated, 832);
    private.egress = EgressPolicy::Public;
    assert_eq!(admission::reserved_memory_mib(&private)? - public, 64);

    let mut store = ControllerStore::open(&worker.root.controller_db())?;
    let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
    snapshot.supervisor = host::process_identity(process.0.id())?;
    snapshot.runtime = ProcessState::Running {
        process: snapshot.supervisor.clone(),
    };
    snapshot.observed = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(0)),
    };
    let path = worker.root.attempt(instance.attempt).status();
    host::atomic_json(&path, &snapshot)?;
    worker.reconcile(&mut store)?;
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
    host::atomic_json(&path, &snapshot)?;
    worker.reconcile(&mut store)?;
    assert_eq!(
        worker
            .reservations(slice::from_ref(&instance), None)?
            .memory_mib,
        0
    );
    worker.reconcile(&mut store)?;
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
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        snapshot.observed
    );
    Ok(())
}

#[test]
fn test_unknown_outcome_releases_resources_only_after_actual_termination_proof()
-> Result<(), Box<dyn Error>> {
    for vmm in [
        None,
        Some(ProcessState::Starting),
        Some(ProcessState::Running {
            process: host::process_identity(std::process::id())?,
        }),
        Some(ProcessState::Exited { code: None }),
    ] {
        let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(EgressPolicy::Public)?;
        let terminated = matches!(vmm, Some(ProcessState::Exited { .. }));
        snapshot.observed = ObservedState::Unknown {
            reason: "network owner interrupted application execution".into(),
        };
        let mut store = ControllerStore::open(&worker.root.controller_db())?;
        store.observe_instance(instance.id, instance.attempt, snapshot.observed.clone())?;
        let directory = worker.root.attempt(instance.attempt);
        if let Some(vmm) = vmm {
            if matches!(vmm, ProcessState::Running { .. }) {
                snapshot.supervisor = host::process_identity(std::process::id())?;
            }
            snapshot.runtime = vmm;
            host::atomic_json(&directory.status(), &snapshot)?;
        } else {
            // Missing metadata is not evidence that a previously admitted
            // execution stopped, even if its launch intent also vanished.
            fs::remove_file(directory.launch_intent())?;
            worker.journal.put(&WorkerRecord {
                instance: instance.id,
                attempt: instance.attempt,
                host_boot_id: worker.boot.clone(),
                supervisor: Some(snapshot.supervisor.clone()),
                observed: snapshot.observed.clone(),
                cleanup: CleanupState::Pending,
            })?;
        }
        worker.reconcile(&mut store)?;
        let retained = store.find_instance(instance.id)?;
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
                admission::reserved_memory_mib(&retained.spec)?
            }
        );
        assert_eq!(retained.attempt, instance.attempt);
        assert!(worker.children.is_empty());
        if terminated {
            assert_eq!(retained.observed, snapshot.observed);
            worker.reconcile(&mut store)?;
            assert_eq!(
                store.find_instance(instance.id)?.observed,
                snapshot.observed
            );
        }
    }
    Ok(())
}

#[test]
fn test_dead_supervisor_stops_its_orphaned_vmm_without_changing_application_outcome()
-> Result<(), Box<dyn Error>> {
    let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(EgressPolicy::Public)?;
    let mut child = TestProcess(Command::new("sleep").arg("30").spawn()?);
    snapshot.runtime = ProcessState::Running {
        process: host::process_identity(child.0.id())?,
    };
    snapshot.observed = ObservedState::Running {
        application_ready: true,
        readiness: None,
    };
    let mut store = ControllerStore::open(&worker.root.controller_db())?;
    store.observe_instance(instance.id, instance.attempt, snapshot.observed.clone())?;
    let directory = worker.root.attempt(instance.attempt);
    host::atomic_json(&directory.status(), &snapshot)?;
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        worker.reconcile(&mut store)?;
        if child.0.try_wait()?.is_some() && worker.instance_terminated(&instance)? {
            break;
        }
        if Instant::now() >= deadline {
            return Err("orphaned VMM termination was not confirmed".into());
        }
        thread::sleep(Duration::from_millis(10));
    }
    let retained = store.find_instance(instance.id)?;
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
fn test_group_cpu_reservation_requires_current_attempt_termination_proof()
-> Result<(), Box<dyn Error>> {
    let (_files, mut worker, mut instance, _snapshot) = uncreated_attempt(EgressPolicy::None)?;
    instance.worker = Some(worker.journal.node_id()?);
    instance.job_group = Some(JobGroupId::new());
    instance.observed = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(0)),
    };
    assert_eq!(
        worker.reserved_cpus(slice::from_ref(&instance), None)?,
        u64::from(instance.spec.resources.vcpus)
    );
    let mut record = WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: worker.boot.clone(),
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
fn test_not_started_snapshot_proves_no_vmm_was_created() -> Result<(), Box<dyn Error>> {
    let (_files, mut worker, instance, snapshot) = uncreated_attempt(Default::default())?;
    worker.confirm_stopped(&instance, &Some(snapshot))?;
    Ok(())
}

#[test]
fn test_starting_without_a_child_identity_retains_uncertain_execution() -> Result<(), Box<dyn Error>>
{
    let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(Default::default())?;
    snapshot.runtime = ProcessState::Starting;
    assert!(worker.confirm_stopped(&instance, &Some(snapshot)).is_err());
    Ok(())
}

#[test]
fn test_lost_supervisor_does_not_erase_a_confirmed_exit_from_the_worker_journal()
-> Result<(), Box<dyn Error>> {
    let (_files, mut worker, instance, mut snapshot) = uncreated_attempt(Default::default())?;
    snapshot.runtime = ProcessState::Running {
        process: snapshot.supervisor.clone(),
    };
    snapshot.observed = ObservedState::Stopped {
        outcome: Some(cell_protocol::ExitOutcome::Code(7)),
    };
    host::atomic_json(&worker.root.attempt(instance.attempt).status(), &snapshot)?;
    let mut store = ControllerStore::open(&worker.root.controller_db())?;
    store.observe_instance(instance.id, instance.attempt, snapshot.observed.clone())?;
    worker.reconcile(&mut store)?;
    assert_eq!(
        worker
            .journal
            .get(instance.attempt)?
            .ok_or("missing worker record")?
            .observed,
        snapshot.observed
    );
    assert_eq!(
        store.find_instance(instance.id)?.observed,
        snapshot.observed
    );
    Ok(())
}

#[test]
fn test_missing_supervisor_metadata_keeps_stop_and_removal_ownership() -> Result<(), Box<dyn Error>>
{
    for action in [OperationKind::Stop, OperationKind::Remove] {
        let (_files, mut worker, instance, _snapshot) = uncreated_attempt(EgressPolicy::None)?;
        let mut process = TestProcess(Command::new("sleep").arg("30").spawn()?);
        let mut store = ControllerStore::open(&worker.root.controller_db())?;
        let directory = worker.root.attempt(instance.attempt);
        fs::remove_file(directory.launch_intent())?;
        let private = worker.root.join("instances").join(instance.id.to_string());
        host::private_directory(&private)?;
        fs::write(private.join("private.ext4"), "retain execution data")?;
        worker.journal.put(&WorkerRecord {
            instance: instance.id,
            attempt: instance.attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: Some(host::process_identity(process.0.id())?),
            observed: ObservedState::Unknown {
                reason: "supervisor metadata disappeared".into(),
            },
            cleanup: CleanupState::Pending,
        })?;
        if action == OperationKind::Remove {
            store.observe_instance(
                instance.id,
                instance.attempt,
                ObservedState::Stopped { outcome: None },
            )?;
        }
        store.request_operation(instance.id, RequestId::new(), action)?;
        for supervisor_live in [true, false] {
            if !supervisor_live {
                process.0.kill()?;
                process.0.wait()?;
            }
            worker.reconcile(&mut store)?;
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
            assert_ne!(
                store.find_instance(instance.id)?.observed,
                ObservedState::Removed
            );
        }
    }
    Ok(())
}

#[test]
fn test_interrupted_cleanup_uses_durable_proof_after_supervisor_metadata_is_gone()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    let paths = || DriverPaths {
        cell: PathBuf::from("/unused/cell"),
        firecracker: Some(Firecracker {
            firecracker: PathBuf::from("/unused/firecracker"),
            jailer: PathBuf::from("/unused/jailer"),
        }),
        docker: None,
    };
    let mut worker = Worker::open(WorkerConfig::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        paths(),
    ))?;
    let mut store = ControllerStore::open(&root.controller_db())?;
    let instance = store
        .create_instance(NewInstance::new(
            RequestId::new(),
            InstanceSpec {
                isolation: Default::default(),
                runtime: InstanceRuntime::Firecracker,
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
                name: "cleanup".to_owned(),
                image: "unused".to_owned(),
                argv: vec!["/app/hello".to_owned()],
                environment: Default::default(),
                process: Default::default(),
                resources: Resources::default(),
            },
        ))?
        .instance;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(instance.id, RequestId::new(), OperationKind::Remove)?;
    let directory = root.attempt(instance.attempt);
    host::private_directory(&directory)?;
    fs::write(
        directory.launch_intent(),
        "supervisor metadata was removed first",
    )?;
    let private = root.join("instances").join(instance.id.to_string());
    host::private_directory(&private)?;
    fs::write(private.join("private.ext4"), "retained data")?;
    let unrelated = root.join("instances/unrelated");
    fs::write(&unrelated, "preserve")?;
    // No proof means an uncertain launch must retain its storage.
    worker.reconcile(&mut store)?;
    assert!(private.exists());
    assert_eq!(store.list_instances()?.len(), 1);
    worker.journal.put(&WorkerRecord {
        instance: instance.id,
        attempt: instance.attempt,
        host_boot_id: worker.boot.clone(),
        supervisor: None,
        observed: ObservedState::Stopped { outcome: None },
        cleanup: CleanupState::TerminationConfirmed,
    })?;
    drop(worker);
    let mut reopened = Worker::open(WorkerConfig::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        paths(),
    ))?;
    reopened.reconcile(&mut store)?;
    assert!(store.list_instances()?.is_empty());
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
fn test_workload_completion_cannot_hide_previous_attempts_from_removal_and_restart_checks()
-> Result<(), Box<dyn Error>> {
    let temporary = tempfile::tempdir()?;
    let root = temporary.path().join("owned");
    let paths = DriverPaths {
        cell: "/unused/cell".into(),
        firecracker: Some(Firecracker {
            firecracker: "/unused/firecracker".into(),
            jailer: "/unused/jailer".into(),
        }),
        docker: None,
    };
    let mut worker = Worker::open(WorkerConfig::new(
        root.clone(),
        RuntimeMode::DiagnosticUnjailed,
        paths,
    ))?;
    let mut store = ControllerStore::open(&root.controller_db())?;
    let spec: InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":"completed","image":"a".repeat(64),"argv":["/app"],"environment":{},"resources":Resources::default()}),
    )?;
    let first = store
        .create_instance(NewInstance::new(RequestId::new(), spec))?
        .instance;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    store.request_operation(first.id, RequestId::new(), OperationKind::Start)?;
    let last = store.find_instance("completed")?;
    store.observe_instance(
        last.id,
        last.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    for attempt in [first.attempt, last.attempt] {
        let directory = root.attempt(attempt);
        host::private_directory(&directory)?;
        fs::write(directory.join("retained"), "owned attempt")?;
        worker.journal.put(&WorkerRecord {
            instance: first.id,
            attempt,
            host_boot_id: worker.boot.clone(),
            supervisor: None,
            observed: ObservedState::Stopped { outcome: None },
            cleanup: CleanupState::TerminationConfirmed,
        })?;
    }
    store.capture_service_completion(
        last.id,
        last.attempt,
        &Default::default(),
        &Default::default(),
    )?;
    assert_eq!(store.list_attempts("completed")?.len(), 1);
    assert_eq!(store.list_execution_attempts(first.id)?.len(), 2);
    store.request_operation(last.id, RequestId::new(), OperationKind::Remove)?;
    worker.reconcile(&mut store)?;
    assert_eq!(
        store.find_instance(first.id)?.observed,
        ObservedState::Removed
    );
    for attempt in [first.attempt, last.attempt] {
        assert!(!root.attempt(attempt).exists());
        assert_eq!(
            worker
                .journal
                .get(attempt)?
                .ok_or("missing cleanup proof")?
                .cleanup,
            CleanupState::ResourcesRemoved
        );
    }
    recovery::check_worker_history(&root)?;
    Ok(())
}
