use super::*;
use crate::{
    domain::{DesiredState, NamedCreation, OperationKind, RunSpec},
    node::{Capacity, Scheduling},
    store::ControllerStore,
};

type Result = std::result::Result<(), Box<dyn std::error::Error>>;

#[test]
fn test_targeted_run_waits_for_its_worker_and_replays_without_rechecking_capacity() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let mut candidates = [candidate(0), candidate(16)];
    let target = candidates[0].node;
    let alternative = candidates[1].node;
    let request = RequestId::new();
    let (named, spec) = input("selected")?;
    let source = crate::domain::RunSource::Preparation {
        preparation: crate::domain::PreparationId::new(),
    };
    store.begin_run_on(request, named.run.clone(), source.clone(), Some(target))?;
    for _ in 0..2 {
        assert!(matches!(
            store.create_targeted_run(request, named.clone(), spec.clone(), target, &candidates),
            Err(StoreError::Busy(_))
        ));
        assert!(store.list()?.is_empty());
        drop(store);
        store = ControllerStore::open(&path)?;
        let intent = store.run_intent(request)?.ok_or("lost queued target")?;
        assert_eq!(intent.worker, Some(target));
        assert_eq!(intent.source, source);
    }
    candidates[0].report.capacity.logical_cpus = 1;
    let created =
        store.create_targeted_run(request, named.clone(), spec.clone(), target, &candidates)?;
    assert_eq!(created.instance.worker, Some(target));
    let replay = store.create_targeted_run(request, named.clone(), spec.clone(), target, &[])?;
    assert_eq!(
        (
            replay.instance.id,
            replay.instance.attempt,
            replay.operation.id
        ),
        (
            created.instance.id,
            created.instance.attempt,
            created.operation.id
        )
    );
    assert!(matches!(
        store.create_targeted_run(request, named, spec, alternative, &[]),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn test_targeted_input_errors_are_not_hidden_by_capacity_pressure() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let target = candidate(0);
    let (named, mut spec) = input("invalid-storage")?;
    spec.mounts.push(crate::volume::Mount {
        volume: crate::domain::VolumeId::new(),
        target: "/data".into(),
        read_only: false,
    });
    assert!(matches!(
        store.create_targeted_run(
            RequestId::new(),
            named,
            spec,
            target.node,
            std::slice::from_ref(&target)
        ),
        Err(StoreError::VolumeNotFound(_))
    ));
    assert!(store.list()?.is_empty());
    Ok(())
}

#[test]
fn test_peer_networking_memory_remains_reserved_before_workload_placement() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let mut worker = candidate(1);
    worker.report.capacity.memory_total_mib = 800;
    worker.report.capacity.memory_available_mib = 800;
    worker.report.peer_network = Some(cell_p2p::MemoryReservation {
        version: cell_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    let request = RequestId::new();
    let (named, spec) = input("peer-budget")?;
    assert!(matches!(
        store.create_scheduled_run(request, named, spec, std::slice::from_ref(&worker)),
        Err(StoreError::Busy(_))
    ));
    assert!(store.list()?.is_empty());
    worker.report.peer_network = None;
    let (named, spec) = input("peer-budget")?;
    let created =
        store.create_scheduled_run(request, named, spec, std::slice::from_ref(&worker))?;
    assert_eq!(created.instance.worker, Some(worker.node));
    Ok(())
}

#[test]
fn test_terminated_group_jobs_release_compute_but_retain_disk_reservations() -> Result {
    use crate::store::job_groups::Observation;

    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let group = store.create_job_group(
        RequestId::new(),
        crate::job_group::Spec {
            name: "batch".into(),
            concurrency: 1.try_into()?,
        },
    )?;
    let definition = serde_json::from_value(
        serde_json::json!({"name":"member","kind":"job","image":"test","egress":"none","resources":{"cpu":1,"memory":"128MiB","writable":"32MiB"}}),
    )?;
    let workload = store.submit_group_job("batch", RequestId::new(), definition)?;
    let member = store.group_memberships()?.pop().ok_or("missing member")?;
    let run = store.job_run("member", workload.job.ok_or("missing run")?)?;
    let now = crate::host::boot_time()?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: run.clone(),
            instance: None,
            terminated: true,
        }],
        &now,
    )?;
    let replica = workload.job_replica().ok_or("missing replica")?;
    let (named, spec) = input("first")?;
    let mut worker = candidate(1);
    worker.report.capacity.memory_total_mib = 800;
    worker.report.capacity.memory_available_mib = 800;
    let creation = store.create_scheduled_run(
        replica.run_request,
        named,
        spec,
        std::slice::from_ref(&worker),
    )?;
    assert_eq!(creation.instance.job_group, Some(group.id));
    store.observe_replica(
        workload.id,
        replica.id,
        &replica.state,
        crate::workload::State::Bound {
            instance: creation.instance.id,
        },
    )?;
    let connection = Connection::open(&path)?;
    let (_, next) = input("next")?;
    assert!(matches!(
        select(
            &connection,
            RequestId::new(),
            &next,
            std::slice::from_ref(&worker)
        ),
        Err(StoreError::Busy(_))
    ));
    store.observe(
        creation.instance.id,
        creation.instance.attempt,
        ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(0)),
        },
    )?;
    let mut finished = run.clone();
    finished.attempts = 1;
    finished.state = crate::job::State::Finished {
        result: crate::job::Outcome::Exited {
            attempt: creation.instance.attempt,
            outcome: cell_protocol::ExitOutcome::Code(0),
        },
    };
    store.observe_job(&run, &finished)?;
    let member = store.group_memberships()?.pop().ok_or("missing member")?;
    let instance = store.get(&creation.instance.id.to_string())?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: finished.clone(),
            instance: Some(instance.clone()),
            terminated: false,
        }],
        &now,
    )?;
    assert!(matches!(
        select(
            &connection,
            RequestId::new(),
            &next,
            std::slice::from_ref(&worker)
        ),
        Err(StoreError::Busy(_))
    ));
    let member = store.group_memberships()?.pop().ok_or("missing member")?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: finished,
            instance: Some(instance),
            terminated: true,
        }],
        &now,
    )?;
    assert_eq!(
        select(
            &connection,
            RequestId::new(),
            &next,
            std::slice::from_ref(&worker)
        )?,
        worker.node
    );
    worker.report.capacity.storage_available_bytes = 560 * 1024 * 1024;
    assert!(
        crate::admission::Reservations {
            memory_mib: 0,
            disk_bytes: 32 * 1024 * 1024
        }
        .fits_disk(worker.report.capacity.storage_available_bytes, 0)
    );
    assert!(matches!(
        select(
            &connection,
            RequestId::new(),
            &next,
            std::slice::from_ref(&worker)
        ),
        Err(StoreError::Busy(_))
    ));
    Ok(())
}

#[test]
fn private_placement_requires_direct_gateway_and_reserves_private_helpers() -> Result {
    let root = tempfile::tempdir()?;
    let _store = ControllerStore::open(&root.path().join("controller.db"))?;
    let connection = Connection::open(root.path().join("controller.db"))?;
    let (_, mut spec) = input("private-capability")?;
    spec.private_network = Some(crate::private_network::Attachment {
        network: crate::domain::NetworkId::new(),
        provide: vec![],
        allow: vec![],
    });
    let mut worker = candidate(2);
    for version in [None, Some(crate::private_network::VERSION + 1)] {
        worker.report.private_network_version = version;
        assert!(matches!(
            select(
                &connection,
                RequestId::new(),
                &spec,
                std::slice::from_ref(&worker)
            ),
            Err(StoreError::Busy(_))
        ));
    }
    worker.report.private_network_version = Some(crate::private_network::VERSION);
    worker.report.ingress = None;
    assert!(matches!(
        select(
            &connection,
            RequestId::new(),
            &spec,
            std::slice::from_ref(&worker)
        ),
        Err(StoreError::Busy(_))
    ));
    worker.report.ingress = Some(crate::node::Ingress::Direct {
        version: crate::cluster::ingress::VERSION,
        endpoint: "127.0.0.2:9000".parse()?,
    });
    assert_eq!(
        select(
            &connection,
            RequestId::new(),
            &spec,
            std::slice::from_ref(&worker)
        )?,
        worker.node
    );
    let scheduling = worker
        .report
        .scheduling
        .as_ref()
        .ok_or("missing scheduling capability")?;
    worker.report.capacity.memory_available_mib = u64::from(spec.resources.memory_mib)
        + scheduling.overhead_mib
        + scheduling.public_egress_mib
        + 63;
    assert!(matches!(
        select(
            &connection,
            RequestId::new(),
            &spec,
            std::slice::from_ref(&worker)
        ),
        Err(StoreError::Busy(_))
    ));
    Ok(())
}

#[test]
fn secret_workloads_require_the_supported_worker_delivery_capability() -> Result {
    let root = tempfile::tempdir()?;
    let _store = ControllerStore::open(&root.path().join("controller.db"))?;
    let connection = Connection::open(root.path().join("controller.db"))?;
    let (_, mut spec) = input("secret-capability")?;
    spec.secret_environment.insert(
        "TOKEN".into(),
        crate::domain::SecretReference {
            id: uuid::Uuid::new_v4(),
            revision: std::num::NonZeroU64::MIN,
        },
    );
    let mut worker = candidate(2);
    for version in [None, Some(crate::secrets::ENVIRONMENT_VERSION + 1)] {
        worker.report.secret_environment_version = version;
        assert!(matches!(
            select(
                &connection,
                RequestId::new(),
                &spec,
                std::slice::from_ref(&worker)
            ),
            Err(StoreError::Busy(_))
        ));
    }
    worker.report.secret_environment_version = Some(crate::secrets::ENVIRONMENT_VERSION);
    assert_eq!(
        select(
            &connection,
            RequestId::new(),
            &spec,
            std::slice::from_ref(&worker)
        )?,
        worker.node
    );
    Ok(())
}

#[test]
fn draining_nodes_are_excluded_atomically_and_existing_placement_receipts_still_replay() -> Result {
    let root = tempfile::tempdir()?;
    let mut store = ControllerStore::open(&root.path().join("controller.db"))?;
    let workers = [candidate(2), candidate(2)];
    store.drain_node(
        workers[0].node,
        crate::drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_seconds: 60,
        },
        crate::host::unix_millis()?,
    )?;
    let (input, spec) = input("placed")?;
    let request = RequestId::new();
    let selected = store.create_scheduled_run(request, input.clone(), spec.clone(), &workers)?;
    assert_eq!(selected.instance.worker, Some(workers[1].node));
    store.drain_node(
        workers[1].node,
        crate::drain::DrainRequest {
            request_id: RequestId::new(),
            timeout_seconds: 60,
        },
        crate::host::unix_millis()?,
    )?;
    assert_eq!(
        store
            .create_scheduled_run(request, input, spec, &workers)?
            .instance
            .id,
        selected.instance.id
    );
    let (input, spec) = self::input("waiting")?;
    let blocked = RequestId::new();
    assert!(matches!(
        store.create_scheduled_run(blocked, input.clone(), spec.clone(), &workers),
        Err(StoreError::Busy(_))
    ));
    assert!(store.creation(blocked)?.is_none());
    store.resume_node(
        workers[0].node,
        RequestId::new(),
        crate::host::unix_millis()?,
    )?;
    assert_eq!(
        store
            .create_scheduled_run(blocked, input, spec, &workers)?
            .instance
            .worker,
        Some(workers[0].node)
    );
    Ok(())
}

#[test]
fn volume_placement_pins_storage_and_never_falls_back_to_another_worker() -> Result {
    use crate::volume::{Mount, VolumeSpec, VolumeState};
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let workers = [candidate(2), candidate(8)];
    let volume_spec = VolumeSpec {
        filesystem: crate::volume::Filesystem::Ext4,
        name: "data".into(),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume =
        store.create_volume_on(RequestId::new(), volume_spec.clone(), Some(workers[0].node))?;
    let connection = Connection::open(&path)?;
    let (_, mut spec) = input("volume-placement")?;
    spec.mounts = vec![Mount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    assert!(select(&connection, RequestId::new(), &spec, &workers).is_err());
    store.observe_volume(volume.id, VolumeState::Ready)?;
    assert_eq!(
        select(&connection, RequestId::new(), &spec, &workers)?,
        workers[0].node
    );
    assert!(matches!(
        select(&connection, RequestId::new(), &spec, &workers[1..]),
        Err(StoreError::Busy(_))
    ));
    let second = store.create_volume_on(
        RequestId::new(),
        VolumeSpec {
            name: "other".into(),
            ..volume_spec.clone()
        },
        Some(workers[1].node),
    )?;
    store.observe_volume(second.id, VolumeState::Ready)?;
    spec.mounts.push(Mount {
        volume: second.id,
        target: "/other".into(),
        read_only: true,
    });
    assert!(matches!(
        select(&connection, RequestId::new(), &spec, &workers),
        Err(StoreError::Conflict(_))
    ));
    let local = store.create_volume(
        RequestId::new(),
        VolumeSpec {
            name: "local".into(),
            ..volume_spec
        },
    )?;
    store.observe_volume(local.id, VolumeState::Ready)?;
    spec.mounts.truncate(1);
    spec.mounts[0].volume = local.id;
    assert!(matches!(
        select(&connection, RequestId::new(), &spec, &workers),
        Err(StoreError::Conflict(_))
    ));
    Ok(())
}

#[test]
fn published_services_require_an_active_data_route_with_the_supported_protocol() -> Result {
    let root = tempfile::tempdir()?;
    let _store = ControllerStore::open(&root.path().join("controller.db"))?;
    let connection = Connection::open(root.path().join("controller.db"))?;
    let (_, mut spec) = input("published")?;
    spec.published_ports = vec!["127.0.0.1:18080:8080".parse()?];
    let mut worker = candidate(2);
    let request = RequestId::new();
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(crate::node::Ingress::Direct {
        version: crate::cluster::ingress::VERSION,
        endpoint: "127.0.0.1:19000".parse()?,
    });
    assert_eq!(
        select(&connection, request, &spec, std::slice::from_ref(&worker))?,
        worker.node
    );
    worker.report.ingress = Some(crate::node::Ingress::Outbound {
        version: crate::cluster::ingress::VERSION,
        relay: NodeId::new(),
        endpoint: "127.0.0.1:19000".parse()?,
        connected: false,
    });
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(crate::node::Ingress::Outbound {
        version: crate::cluster::ingress::VERSION,
        relay: NodeId::new(),
        endpoint: "127.0.0.1:19000".parse()?,
        connected: true,
    });
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    worker.report.attachment_version = Some(crate::cluster::attachments::DIRECT_CAPABILITY);
    assert_eq!(
        select(&connection, request, &spec, std::slice::from_ref(&worker))?,
        worker.node
    );
    worker.report.ingress = Some(crate::node::Ingress::Direct {
        version: crate::cluster::ingress::VERSION + 1,
        endpoint: "127.0.0.1:19000".parse()?,
    });
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(crate::node::Ingress::Direct {
        version: crate::cluster::ingress::VERSION,
        endpoint: "203.0.113.1:19000".parse()?,
    });
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    let peer = cell_p2p::PeerId::random();
    worker.report.peer_network = Some(cell_p2p::MemoryReservation {
        version: cell_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    worker.report.ingress = Some(crate::node::Ingress::Libp2p {
        version: crate::cluster::ingress::VERSION,
        peer,
        connected: false,
    });
    assert!(select(&connection, request, &spec, std::slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(crate::node::Ingress::Libp2p {
        version: crate::cluster::ingress::VERSION,
        peer,
        connected: true,
    });
    assert_eq!(
        select(&connection, request, &spec, std::slice::from_ref(&worker))?,
        worker.node
    );
    Ok(())
}

fn candidate(cpu: usize) -> Candidate {
    let node = NodeId::new();
    Candidate {
        node,
        report: Inspection {
            peer_network: None,
            ingress: None,
            remote_volume_version: Some(crate::remote_volumes::VERSION),
            management_version: None,
            remote_copy_version: None,
            workspace_data_version: None,
            workspace_storage_version: None,
            attachment_version: None,
            id: node,
            private_network_version: None,
            secret_environment_version: None,
            restricted_egress_version: None,
            execution_version: Some(crate::execution::VERSION),
            execution_error: None,
            boot_id: "test".into(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtime: "firecracker".into(),
            diagnostic_unjailed: true,
            scheduling: Some(Scheduling {
                history_version: Some(crate::retention::REMOTE_VERSION),
                jobs_version: Some(crate::job::REMOTE_VERSION),
                version: 1,
                labels: BTreeMap::from([("zone".into(), "a".into())]),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
            }),
            capacity: Capacity {
                logical_cpus: cpu,
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_total_bytes: 8 << 30,
                storage_available_bytes: 8 << 30,
            },
        },
    }
}
fn input(
    name: &str,
) -> std::result::Result<(NamedCreation, InstanceSpec), Box<dyn std::error::Error>> {
    let spec: InstanceSpec = serde_json::from_value(
        serde_json::json!({"name":name,"image":"a".repeat(64),"argv":["/bin/true"],"env":{},"resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
    )?;
    let run: RunSpec = serde_json::from_value(
        serde_json::json!({"name":name,"image":"test","resources":spec.resources}),
    )?;
    Ok((
        NamedCreation {
            run,
            manifest: format!("sha256:{}", "b".repeat(64)).parse()?,
        },
        spec,
    ))
}

#[test]
fn stale_capacity_cannot_allocate_the_same_cpu_twice_and_replay_keeps_its_node() -> Result {
    let root = tempfile::tempdir()?;
    let path = root.path().join("controller.db");
    let mut store = ControllerStore::open(&path)?;
    let candidates = [candidate(1)];
    let request = RequestId::new();
    let (run, spec) = input("first")?;
    let first = store.create_scheduled_run(request, run.clone(), spec.clone(), &candidates)?;
    let (other, second) = input("second")?;
    assert!(matches!(
        store.create_scheduled_run(RequestId::new(), other.clone(), second.clone(), &candidates),
        Err(StoreError::Busy(_))
    ));
    // Rebuilding a disposable projection retains the allocation and receipt.
    drop(store);
    std::fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&path)?;
    assert_eq!(
        store
            .create_scheduled_run(request, run, spec, &[])?
            .instance
            .id,
        first.instance.id
    );
    assert!(matches!(
        store.create_scheduled_run(RequestId::new(), other, second, &candidates),
        Err(StoreError::Busy(_))
    ));
    Ok(())
}

#[test]
fn stopped_deleting_and_unknown_instances_hold_capacity_until_removed() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let candidates = [candidate(1)];
    let (run, spec) = input("first")?;
    let first = store
        .create_scheduled_run(RequestId::new(), run, spec, &candidates)?
        .instance;
    store.observe(
        first.id,
        first.attempt,
        ObservedState::Unknown {
            reason: "worker disconnected".into(),
        },
    )?;
    let (waiting, pending) = input("uncertain")?;
    assert!(
        store
            .create_scheduled_run(RequestId::new(), waiting, pending, &candidates)
            .is_err()
    );
    store.request(first.id, RequestId::new(), OperationKind::Stop)?;
    store.observe(
        first.id,
        first.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let (run, spec) = input("second")?;
    assert!(
        store
            .create_scheduled_run(RequestId::new(), run.clone(), spec.clone(), &candidates)
            .is_err()
    );
    store.request(first.id, RequestId::new(), OperationKind::Remove)?;
    assert_eq!(store.get("first")?.desired, DesiredState::Absent);
    assert!(
        store
            .create_scheduled_run(RequestId::new(), run.clone(), spec.clone(), &candidates)
            .is_err()
    );
    store.observe(first.id, first.attempt, ObservedState::Removed)?;
    assert_eq!(
        store
            .create_scheduled_run(RequestId::new(), run, spec, &candidates)?
            .instance
            .worker,
        Some(candidates[0].node)
    );
    Ok(())
}

#[test]
fn labels_capabilities_and_each_resource_bound_filter_candidates() -> Result {
    let (_, spec) = input("first")?;
    let mut worker = candidate(1);
    assert!(labels_match(
        &BTreeMap::from([("zone".into(), "a".into())]),
        &worker.report
    ));
    assert!(!labels_match(
        &BTreeMap::from([("zone".into(), "b".into())]),
        &worker.report
    ));
    // Every change below independently makes an otherwise fitting node ineligible.
    for axis in [
        "cpu",
        "memory",
        "available",
        "disk",
        "arch",
        "execution",
        "scheduling",
        "egress",
    ] {
        worker.report = candidate(1).report;
        let mut requested = spec.clone();
        match axis {
            "cpu" => worker.report.capacity.logical_cpus = 0,
            "memory" => worker.report.capacity.memory_total_mib = 767,
            "available" => worker.report.capacity.memory_available_mib = 767,
            "disk" => worker.report.capacity.storage_available_bytes = (512 + 31) * 1024 * 1024,
            "arch" => worker.report.architecture = "aarch64".into(),
            "execution" => worker.report.execution_version = None,
            "scheduling" => worker.report.scheduling = None,
            "egress" => requested.egress = EgressPolicy::Public,
            _ => unreachable!(),
        }
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let (run, _) = input("first")?;
        assert!(
            store
                .create_scheduled_run(
                    RequestId::new(),
                    run,
                    requested,
                    std::slice::from_ref(&worker)
                )
                .is_err(),
            "{axis}"
        );
    }
    Ok(())
}

#[test]
fn blocked_placement_separates_capacity_waits_from_missing_capabilities() -> Result {
    let blocked = |requested: &InstanceSpec,
                   workers: &[Candidate]|
     -> std::result::Result<&'static str, Box<dyn std::error::Error>> {
        let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let (mut run, _) = input("blocked")?;
        run.run.egress = requested.egress;
        match store.create_scheduled_run(RequestId::new(), run, requested.clone(), workers) {
            Err(StoreError::Busy(message)) => Ok(message),
            other => Err(format!("expected a queued placement: {:?}", other.err()).into()),
        }
    };
    let full = || {
        let mut worker = candidate(1);
        worker.report.capacity.logical_cpus = 0;
        worker
    };
    let incapable = || {
        let mut worker = candidate(1);
        worker.report.execution_version = None;
        worker
    };
    let (_, spec) = input("blocked")?;
    let mut public = spec.clone();
    public.egress = EgressPolicy::Public;
    assert!(blocked(&spec, &[full()])?.contains("waiting for capacity"));
    assert!(blocked(&spec, &[incapable()])?.contains("execution runtime"));
    // One capable but full worker means waiting, even beside an incapable one.
    assert!(blocked(&spec, &[incapable(), full()])?.contains("waiting for capacity"));
    assert!(blocked(&public, &[candidate(1)])?.contains("public egress"));
    assert!(blocked(&spec, &[])?.contains("no online enrolled worker"));
    Ok(())
}

#[test]
fn spreading_accounts_for_already_reserved_manual_instances() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let candidates = [candidate(2), candidate(2)];
    let (run, spec) = input("manual")?;
    store.create_test_run_on(RequestId::new(), run, spec, Some(candidates[0].node))?;
    let (run, spec) = input("placed")?;
    assert_eq!(
        store
            .create_scheduled_run(RequestId::new(), run, spec, &candidates)?
            .instance
            .worker,
        Some(candidates[1].node)
    );
    Ok(())
}

#[test]
fn replica_spreading_precedes_lower_total_cpu_usage() -> Result {
    let mut store = ControllerStore::open(std::path::Path::new(":memory:"))?;
    let candidates = [candidate(4), candidate(4)];
    let declaration: crate::workload::Spec = serde_json::from_value(serde_json::json!({
        "name":"distributed", "kind":"service", "image":"test", "replicas":2,
        "egress":"none", "placement":{"mode":"cluster"}
    }))?;
    let workload = store.deploy_workload(RequestId::new(), declaration)?;
    let (run, spec) = input("sibling-one")?;
    store.create_scheduled_run(
        workload.replicas[0].run_request,
        run,
        spec,
        &candidates[..1],
    )?;
    for name in ["other-one", "other-two"] {
        let (run, spec) = input(name)?;
        store.create_test_run_on(RequestId::new(), run, spec, Some(candidates[1].node))?;
    }
    let (run, spec) = input("sibling-two")?;
    assert_eq!(
        store
            .create_scheduled_run(workload.replicas[1].run_request, run, spec, &candidates)?
            .instance
            .worker,
        Some(candidates[1].node)
    );
    Ok(())
}

#[test]
fn legacy_definitions_keep_local_wire_shape_and_cluster_accepts_publications_but_rejects_instance_restarts()
-> Result {
    let legacy =
        serde_json::json!({"name":"legacy", "kind":"service", "image":"test", "egress":"none"});
    let spec: crate::workload::Spec = serde_json::from_value(legacy.clone())?;
    assert_eq!(spec.placement, crate::workload::Placement::Local);
    assert!(serde_json::to_value(&spec)?.get("placement").is_none());
    let mut value = legacy;
    value["placement"] = serde_json::json!({"mode":"cluster"});
    value["publish"] = serde_json::json!(["127.0.0.1:8080:80"]);
    serde_json::from_value::<crate::workload::Spec>(value.clone())?.validate()?;
    value["restart"] = serde_json::json!("on-failure");
    assert!(
        serde_json::from_value::<crate::workload::Spec>(value)?
            .validate()
            .is_err()
    );
    Ok(())
}
