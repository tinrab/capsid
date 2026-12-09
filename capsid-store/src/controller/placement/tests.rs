use std::{
    collections::{BTreeMap, BTreeSet},
    fs, slice,
};

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, EgressPolicy, Isolation, NamedCreation, NetworkId, OperationKind, PreparationId,
    RunSpec, Runtime, Valid, VolumeId,
    cluster::Labels,
    drain::DrainRequest,
    job::Outcome,
    placement::{Preference, Refusal, Rejection, Resource as Shortage, WorkerRejection},
    private_network::Attachment,
    run::RunSource,
    time::UnixMillis,
    versions,
    workload::{Placement, Spec, Workload},
};
use capsid_placement::{
    labels_match,
    node::{Capability, Capacity, Ingress, Report, Scheduling},
    reservation::Reservations,
};

use crate::{
    ControllerStore, NewInstance,
    controller::placement::*,
    testing::{self, valid_name},
};

#[test]
fn test_targeted_run_waits_for_its_worker_and_replays_without_rechecking_capacity() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let mut candidates = [candidate(0), candidate(16)];
    let target = candidates[0].node;
    let alternative = candidates[1].node;
    let request = RequestId::new();
    let (named, spec) = input("selected")?;
    let source = RunSource::Preparation {
        preparation: PreparationId::new(),
    };
    store.begin_run_on(request, named.run.clone(), source.clone(), Some(target))?;
    for _ in 0..2 {
        assert!(matches!(
            store.create_instance(
                NewInstance::new(request, spec.clone())
                    .run(named.clone())
                    .targeted(target, &candidates)
            ),
            Err(StoreError::Unplaced(_))
        ));
        assert!(store.list_instances()?.is_empty());
        drop(store);
        store = ControllerStore::open(&Authority::isolated(&path)?)?;
        let intent = store.get_run_intent(request)?.ok_or("lost queued target")?;
        assert_eq!(intent.worker, Some(target));
        assert_eq!(intent.source, source);
    }
    candidates[0].report.capacity.logical_cpus = 1;
    let created = store.create_instance(
        NewInstance::new(request, spec.clone())
            .run(named.clone())
            .targeted(target, &candidates),
    )?;
    assert_eq!(created.instance.worker, Some(target));
    let replay = store.create_instance(
        NewInstance::new(request, spec.clone())
            .run(named.clone())
            .targeted(target, &[]),
    )?;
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
        store.create_instance(
            NewInstance::new(request, spec)
                .run(named)
                .targeted(alternative, &[])
        ),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_targeted_input_errors_are_not_hidden_by_capacity_pressure() -> Result {
    let mut store = testing::store()?;
    let target = candidate(0);
    let (named, mut spec) = input("invalid-storage")?;
    spec.mounts.push(VolumeMount {
        volume: VolumeId::new(),
        target: "/data".into(),
        read_only: false,
    });
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(named)
                .targeted(target.node, slice::from_ref(&target))
        ),
        Err(ref error) if error.is_not_found()
    ));
    assert!(store.list_instances()?.is_empty());
    Ok(())
}

#[test]
fn test_peer_networking_memory_remains_reserved_before_workload_placement() -> Result {
    let mut store = testing::store()?;
    let mut worker = candidate(1);
    worker.report.capacity.memory_total_mib = 800;
    worker.report.capacity.memory_available_mib = 800;
    worker.report.peer_network = Some(capsid_p2p::MemoryReservation {
        version: capsid_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    let request = RequestId::new();
    let (named, spec) = input("peer-budget")?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(request, spec)
                .run(named)
                .scheduled(slice::from_ref(&worker))
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert!(store.list_instances()?.is_empty());
    worker.report.peer_network = None;
    let (named, spec) = input("peer-budget")?;
    let created = store.create_instance(
        NewInstance::new(request, spec)
            .run(named)
            .scheduled(slice::from_ref(&worker)),
    )?;
    assert_eq!(created.instance.worker, Some(worker.node));
    Ok(())
}

#[test]
fn test_terminated_group_jobs_release_compute_but_retain_disk_reservations() -> Result {
    use crate::controller::job_groups::Observation;

    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let group = store.create_job_group(
        RequestId::new(),
        Valid::create(capsid_model::job::group::Spec {
            name: valid_name("batch"),
            concurrency: 1.try_into()?,
        })?,
    )?;
    let definition: Spec = serde_json::from_value(
        serde_json::json!({"name":"member","kind":"job","image":"test","egress":"none","resources":{"vcpus":1,"memory_mib":128,"writable_mib":32}}),
    )?;
    let workload = store.submit_group_job(
        "batch",
        RequestId::new(),
        Valid::create(definition)?,
        UnixMillis::now(),
    )?;
    let member = store
        .list_group_memberships()?
        .pop()
        .ok_or("missing member")?;
    let run = store.find_job_run("member", workload.job.ok_or("missing run")?)?;
    let boot = capsid_host::boot_time()?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: run.clone(),
            instance: None,
            terminated: true,
        }],
        &boot,
    )?;
    let replica = workload.job_replica().ok_or("missing replica")?;
    let (named, spec) = input("first")?;
    let mut worker = candidate(1);
    worker.report.capacity.memory_total_mib = 800;
    worker.report.capacity.memory_available_mib = 800;
    let creation = store.create_instance(
        NewInstance::new(replica.run_request, spec)
            .run(named)
            .scheduled(slice::from_ref(&worker)),
    )?;
    assert_eq!(creation.instance.job_group, Some(group.id));
    store.observe_replica(
        workload.id,
        replica.id,
        &replica.state,
        State::Bound {
            instance: creation.instance.id,
        },
        UnixMillis::now(),
    )?;
    let connection = Connection::open(&path)?;
    let (_, next) = input("next")?;
    assert!(matches!(
        select_worker(
            &connection,
            RequestId::new(),
            &next,
            slice::from_ref(&worker)
        ),
        Err(StoreError::Unplaced(_))
    ));
    store.observe_instance(
        creation.instance.id,
        creation.instance.attempt,
        ObservedState::Stopped {
            outcome: Some(capsid_protocol::ExitOutcome::Code(0)),
        },
    )?;
    let mut finished = run.clone();
    finished.attempts = 1;
    finished.state = capsid_model::job::State::Finished {
        result: Outcome::Exited {
            attempt: creation.instance.attempt,
            outcome: capsid_protocol::ExitOutcome::Code(0),
        },
    };
    store.observe_job(&run, &finished)?;
    let member = store
        .list_group_memberships()?
        .pop()
        .ok_or("missing member")?;
    let instance = store.find_instance(creation.instance.id)?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: finished.clone(),
            instance: Some(instance.clone()),
            terminated: false,
        }],
        &boot,
    )?;
    assert!(matches!(
        select_worker(
            &connection,
            RequestId::new(),
            &next,
            slice::from_ref(&worker)
        ),
        Err(StoreError::Unplaced(_))
    ));
    let member = store
        .list_group_memberships()?
        .pop()
        .ok_or("missing member")?;
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: finished,
            instance: Some(instance),
            terminated: true,
        }],
        &boot,
    )?;
    assert_eq!(
        select_worker(
            &connection,
            RequestId::new(),
            &next,
            slice::from_ref(&worker)
        )?,
        worker.node
    );
    worker.report.capacity.storage_available_bytes = 560 * 1024 * 1024;
    assert!(
        Reservations {
            memory_mib: 0,
            disk_bytes: 32 * 1024 * 1024
        }
        .fits_disk(worker.report.capacity.storage_available_bytes, 0)
    );
    assert!(matches!(
        select_worker(
            &connection,
            RequestId::new(),
            &next,
            slice::from_ref(&worker)
        ),
        Err(StoreError::Unplaced(_))
    ));
    Ok(())
}

#[test]
fn test_private_placement_requires_direct_gateway_and_reserves_private_helpers() -> Result {
    let root = tempfile::tempdir()?;
    let _store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let connection = Connection::open(StateRoot::new(root.path()).controller_db())?;
    let (_, mut spec) = input("private-capability")?;
    spec.private_network = Some(Attachment {
        network: NetworkId::new(),
        provide: vec![],
        allow: vec![],
        callers: vec![],
        http: Vec::new(),
    });
    let mut worker = candidate(2);
    {
        worker
            .report
            .capabilities
            .remove(&Capability::PrivateNetworks);
        assert!(matches!(
            select_worker(
                &connection,
                RequestId::new(),
                &spec,
                slice::from_ref(&worker)
            ),
            Err(StoreError::Unplaced(_))
        ));
    }
    worker
        .report
        .capabilities
        .insert(Capability::PrivateNetworks);
    worker.report.ingress = None;
    assert!(matches!(
        select_worker(
            &connection,
            RequestId::new(),
            &spec,
            slice::from_ref(&worker)
        ),
        Err(StoreError::Unplaced(_))
    ));
    worker.report.ingress = Some(Ingress::Direct {
        version: versions::CLUSTER_PROTOCOL,
        endpoint: "127.0.0.2:9000".parse()?,
    });
    assert_eq!(
        select_worker(
            &connection,
            RequestId::new(),
            &spec,
            slice::from_ref(&worker)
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
        select_worker(
            &connection,
            RequestId::new(),
            &spec,
            slice::from_ref(&worker)
        ),
        Err(StoreError::Unplaced(_))
    ));
    Ok(())
}

#[test]
fn test_draining_nodes_are_excluded_atomically_and_existing_placement_receipts_still_replay()
-> Result {
    let mut store = testing::store()?;
    let workers = [candidate(2), candidate(2)];
    store.drain_node(
        workers[0].node,
        DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        },
        UnixMillis::now(),
    )?;
    let (input, spec) = input("placed")?;
    let request = RequestId::new();
    let selected = store.create_instance(
        NewInstance::new(request, spec.clone())
            .run(input.clone())
            .scheduled(&workers),
    )?;
    assert_eq!(selected.instance.worker, Some(workers[1].node));
    store.drain_node(
        workers[1].node,
        DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .create_instance(
                NewInstance::new(request, spec)
                    .run(input)
                    .scheduled(&workers)
            )?
            .instance
            .id,
        selected.instance.id
    );
    let (input, spec) = self::input("waiting")?;
    let blocked = RequestId::new();
    assert!(matches!(
        store.create_instance(
            NewInstance::new(blocked, spec.clone())
                .run(input.clone())
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert!(store.get_creation(blocked)?.is_none());
    store.resume_node(workers[0].node, RequestId::new(), UnixMillis::now())?;
    assert_eq!(
        store
            .create_instance(
                NewInstance::new(blocked, spec)
                    .run(input)
                    .scheduled(&workers)
            )?
            .instance
            .worker,
        Some(workers[0].node)
    );
    Ok(())
}

#[test]
fn test_volume_placement_pins_storage_and_never_falls_back_to_another_worker() -> Result {
    use capsid_model::{VolumeMount, volume};
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let workers = [candidate(2), candidate(8)];
    let volume_spec = volume::Spec {
        runtime: Default::default(),
        filesystem: volume::Filesystem::Ext4,
        name: valid_name("data"),
        size_mib: 32,
        uid: 0,
        gid: 0,
    };
    let volume = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume_spec.clone())?,
        Some(workers[0].node),
    )?;
    let connection = Connection::open(&path)?;
    let (_, mut spec) = input("volume-placement")?;
    spec.mounts = vec![VolumeMount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    assert!(select_worker(&connection, RequestId::new(), &spec, &workers).is_err());
    store.observe_volume(volume.id, volume::State::Ready)?;
    assert_eq!(
        select_worker(&connection, RequestId::new(), &spec, &workers)?,
        workers[0].node
    );
    assert!(matches!(
        select_worker(&connection, RequestId::new(), &spec, &workers[1..]),
        Err(StoreError::Unplaced(_))
    ));
    let second = store.create_volume_on(
        RequestId::new(),
        Valid::create(volume::Spec {
            name: valid_name("other"),
            ..volume_spec.clone()
        })?,
        Some(workers[1].node),
    )?;
    store.observe_volume(second.id, volume::State::Ready)?;
    spec.mounts.push(VolumeMount {
        volume: second.id,
        target: "/other".into(),
        read_only: true,
    });
    assert!(matches!(
        select_worker(&connection, RequestId::new(), &spec, &workers),
        Err(ref error) if error.category() == Category::Conflict
    ));
    let local = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            name: valid_name("local"),
            ..volume_spec
        })?,
    )?;
    store.observe_volume(local.id, volume::State::Ready)?;
    spec.mounts.truncate(1);
    spec.mounts[0].volume = local.id;
    assert!(matches!(
        select_worker(&connection, RequestId::new(), &spec, &workers),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_published_services_require_an_active_data_route_with_the_supported_protocol() -> Result {
    let root = tempfile::tempdir()?;
    let _store = ControllerStore::open(&Authority::isolated(
        &StateRoot::new(root.path()).controller_db(),
    )?)?;
    let connection = Connection::open(StateRoot::new(root.path()).controller_db())?;
    let (_, mut spec) = input("published")?;
    spec.published_ports = vec!["127.0.0.1:18080:8080".parse()?];
    let mut worker = candidate(2);
    let request = RequestId::new();
    assert!(select_worker(&connection, request, &spec, slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(Ingress::Direct {
        version: versions::CLUSTER_PROTOCOL,
        endpoint: "127.0.0.1:19000".parse()?,
    });
    assert_eq!(
        select_worker(&connection, request, &spec, slice::from_ref(&worker))?,
        worker.node
    );
    worker.report.ingress = Some(Ingress::Direct {
        version: versions::CLUSTER_PROTOCOL + 1,
        endpoint: "127.0.0.1:19000".parse()?,
    });
    assert!(select_worker(&connection, request, &spec, slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(Ingress::Direct {
        version: versions::CLUSTER_PROTOCOL,
        endpoint: "203.0.113.1:19000".parse()?,
    });
    assert!(select_worker(&connection, request, &spec, slice::from_ref(&worker)).is_err());
    let peer = capsid_p2p::PeerId::random();
    worker.report.peer_network = Some(capsid_p2p::MemoryReservation {
        version: capsid_p2p::MEMORY_RESERVATION_VERSION,
        memory_mib: 64,
    });
    worker.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer,
        connected: false,
    });
    assert!(select_worker(&connection, request, &spec, slice::from_ref(&worker)).is_err());
    worker.report.ingress = Some(Ingress::Libp2p {
        version: versions::CLUSTER_PROTOCOL,
        peer,
        connected: true,
    });
    assert_eq!(
        select_worker(&connection, request, &spec, slice::from_ref(&worker))?,
        worker.node
    );
    Ok(())
}

fn candidate(cpu: usize) -> Candidate {
    let node = NodeId::new();
    Candidate {
        node,
        report: Report {
            restore: None,
            peer_network: None,
            ingress: None,
            capabilities: [Capability::RemoteVolumes, Capability::Execution].into(),
            id: node,
            execution_error: None,
            boot_id: "test".into(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            diagnostic_unjailed: true,
            minimum_isolation: Default::default(),
            scheduling: Some(Scheduling {
                labels: Labels::try_from(BTreeMap::from([("zone".into(), "a".into())]))
                    .unwrap_or_else(|error| panic!("invalid test labels: {error}")),
                taints: Labels::default(),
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
                gpus: Default::default(),
            },
        },
    }
}

fn input(name: &str) -> Result<(NamedCreation, InstanceSpec)> {
    let spec: InstanceSpec = testing::small_spec(name);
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
fn test_stale_capacity_cannot_allocate_the_same_cpu_twice_and_replay_keeps_its_node() -> Result {
    let root = tempfile::tempdir()?;
    let path = StateRoot::new(root.path()).controller_db();
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    let candidates = [candidate(1)];
    let request = RequestId::new();
    let (run, spec) = input("first")?;
    let first = store.create_instance(
        NewInstance::new(request, spec.clone())
            .run(run.clone())
            .scheduled(&candidates),
    )?;
    let (other, second) = input("second")?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), second.clone())
                .run(other.clone())
                .scheduled(&candidates)
        ),
        Err(StoreError::Unplaced(_))
    ));
    // Rebuilding a disposable projection retains the allocation and receipt.
    drop(store);
    fs::remove_file(&path)?;
    let mut store = ControllerStore::open(&Authority::isolated(&path)?)?;
    assert_eq!(
        store
            .create_instance(NewInstance::new(request, spec).run(run).scheduled(&[]))?
            .instance
            .id,
        first.instance.id
    );
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), second)
                .run(other)
                .scheduled(&candidates)
        ),
        Err(StoreError::Unplaced(_))
    ));
    Ok(())
}

#[test]
fn test_stopped_deleting_and_unknown_instances_hold_capacity_until_removed() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(1)];
    let (run, spec) = input("first")?;
    let first = store
        .create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&candidates),
        )?
        .instance;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Unknown {
            reason: "worker disconnected".into(),
        },
    )?;
    let (waiting, pending) = input("uncertain")?;
    assert!(
        store
            .create_instance(
                NewInstance::new(RequestId::new(), pending)
                    .run(waiting)
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.request_operation(first.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    let (run, spec) = input("second")?;
    assert!(
        store
            .create_instance(
                NewInstance::new(RequestId::new(), spec.clone())
                    .run(run.clone())
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.request_operation(first.id, RequestId::new(), OperationKind::Remove)?;
    assert_eq!(store.find_instance("first")?.desired, DesiredState::Absent);
    assert!(
        store
            .create_instance(
                NewInstance::new(RequestId::new(), spec.clone())
                    .run(run.clone())
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.observe_instance(first.id, first.attempt, ObservedState::Removed)?;
    assert_eq!(
        store
            .create_instance(
                NewInstance::new(RequestId::new(), spec)
                    .run(run)
                    .scheduled(&candidates)
            )?
            .instance
            .worker,
        Some(candidates[0].node)
    );
    Ok(())
}

#[test]
fn test_labels_capabilities_and_each_resource_bound_filter_candidates() -> Result {
    let (_, spec) = input("first")?;
    let mut worker = candidate(1);
    assert!(labels_match(
        &Labels::try_from(BTreeMap::from([("zone".into(), "a".into())]))?,
        &worker.report
    ));
    assert!(!labels_match(
        &Labels::try_from(BTreeMap::from([("zone".into(), "b".into())]))?,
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
            "execution" => {
                worker.report.capabilities.remove(&Capability::Execution);
            }
            "scheduling" => worker.report.scheduling = None,
            "egress" => requested.egress = EgressPolicy::Public,
            _ => unreachable!(),
        }
        let mut store = testing::store()?;
        let (run, _) = input("first")?;
        assert!(
            store
                .create_instance(
                    NewInstance::new(RequestId::new(), requested)
                        .run(run)
                        .scheduled(slice::from_ref(&worker))
                )
                .is_err(),
            "{axis}"
        );
    }
    Ok(())
}

#[test]
fn test_blocked_placement_separates_capacity_waits_from_missing_capabilities() -> Result {
    let refusal = |requested: &InstanceSpec, workers: &[Candidate]| -> Result<Refusal> {
        let mut store = testing::store()?;
        let (mut run, _) = input("blocked")?;
        run.run.launch.egress = requested.egress;
        match store.create_instance(
            NewInstance::new(RequestId::new(), requested.clone())
                .run(run)
                .scheduled(workers),
        ) {
            Err(StoreError::Unplaced(refusal)) => Ok(*refusal),
            other => Err(format!("expected a queued placement: {:?}", other.err()).into()),
        }
    };
    let blocked = |requested: &InstanceSpec, workers: &[Candidate]| -> Result<String> {
        Ok(refusal(requested, workers)?.to_string())
    };
    let full = || {
        let mut worker = candidate(1);
        worker.report.capacity.logical_cpus = 0;
        worker
    };
    let incapable = || {
        let mut worker = candidate(1);
        worker.report.capabilities.remove(&Capability::Execution);
        worker
    };
    let without_runtime = || {
        let mut worker = candidate(1);
        worker.report.runtimes.clear();
        worker
    };
    let (_, spec) = input("blocked")?;
    let mut public = spec.clone();
    public.egress = EgressPolicy::Public;
    assert!(blocked(&spec, &[full()])?.contains("lack unreserved CPU"));
    assert!(blocked(&spec, &[incapable()])?.contains("execution platform"));
    assert!(blocked(&spec, &[without_runtime()])?.contains("instance's runtime"));
    // One capable but full worker means waiting, even beside an incapable one,
    // and each worker keeps its own reason.
    let (unable, busy) = (incapable(), full());
    let nodes = (unable.node, busy.node);
    let mixed = refusal(&spec, &[unable, busy])?;
    assert!(mixed.to_string().contains("waiting for capacity"));
    assert_eq!(
        mixed.workers,
        vec![
            WorkerRejection {
                node: nodes.1,
                rejection: Rejection::Capacity {
                    resource: Shortage::Cpu,
                },
            },
            WorkerRejection {
                node: nodes.0,
                rejection: Rejection::Execution,
            },
        ]
    );
    assert!(blocked(&public, &[candidate(1)])?.contains("public egress"));
    let mut gvisor = spec.clone();
    gvisor.isolation = Isolation::Gvisor;
    assert!(blocked(&gvisor, &[candidate(1)])?.contains("instance's isolation"));
    let mut docker = spec.clone();
    docker.runtime = Runtime::Docker;
    let mut strict = candidate(1);
    strict.report.runtimes.insert(Runtime::Docker);
    strict.report.minimum_isolation = Isolation::Gvisor;
    assert!(blocked(&docker, &[strict])?.contains("instance's isolation"));
    let mut gpu = docker.clone();
    gpu.resources.gpus = 1;
    let docker_worker = || {
        let mut worker = candidate(1);
        worker.report.runtimes.insert(Runtime::Docker);
        worker
    };
    assert!(blocked(&gpu, &[docker_worker()])?.contains("enough GPUs"));
    let mut with_gpu = docker_worker();
    with_gpu.report.capacity.gpus = 1;
    with_gpu.report.capacity.logical_cpus = 0;
    assert!(blocked(&gpu, &[with_gpu])?.contains("waiting for capacity"));
    let mut capable = full();
    capable.report.capabilities.insert(Capability::Gvisor);
    assert!(blocked(&gvisor, &[capable])?.contains("waiting for capacity"));
    assert!(blocked(&spec, &[])?.contains("no online enrolled worker"));
    Ok(())
}

#[test]
fn test_spreading_accounts_for_already_reserved_manual_instances() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(2), candidate(2)];
    let (run, spec) = input("manual")?;
    store.create_instance(
        NewInstance::new(RequestId::new(), spec)
            .run(run)
            .on(candidates[0].node),
    )?;
    let (run, spec) = input("placed")?;
    assert_eq!(
        store
            .create_instance(
                NewInstance::new(RequestId::new(), spec)
                    .run(run)
                    .scheduled(&candidates)
            )?
            .instance
            .worker,
        Some(candidates[1].node)
    );
    Ok(())
}

#[test]
fn test_replica_spreading_precedes_lower_total_cpu_usage() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(4), candidate(4)];
    let declaration: Spec = serde_json::from_value(serde_json::json!({
        "name":"distributed", "kind":"service", "image":"test", "replicas":2,
        "egress":"none", "placement":{"mode":"cluster"}
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(declaration)?,
        UnixMillis::now(),
    )?;
    let (run, spec) = input("sibling-one")?;
    store.create_instance(
        NewInstance::new(workload.replicas[0].run_request, spec)
            .run(run)
            .scheduled(&candidates[..1]),
    )?;
    for name in ["other-one", "other-two"] {
        let (run, spec) = input(name)?;
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .on(candidates[1].node),
        )?;
    }
    let (run, spec) = input("sibling-two")?;
    assert_eq!(
        store
            .create_instance(
                NewInstance::new(workload.replicas[1].run_request, spec)
                    .run(run)
                    .scheduled(&candidates)
            )?
            .instance
            .worker,
        Some(candidates[1].node)
    );
    Ok(())
}

#[test]
fn test_omitted_placement_keeps_local_wire_shape_and_cluster_accepts_publications_and_restarts()
-> Result {
    let legacy =
        serde_json::json!({"name":"legacy", "kind":"service", "image":"test", "egress":"none"});
    let spec: Spec = serde_json::from_value(legacy.clone())?;
    assert_eq!(spec.template.placement, Placement::Local);
    assert!(serde_json::to_value(&spec)?.get("placement").is_none());
    let mut value = legacy;
    value["placement"] = serde_json::json!({"mode":"cluster"});
    value["published_ports"] = serde_json::json!(["127.0.0.1:8080:80"]);
    Valid::create(serde_json::from_value::<Spec>(value.clone())?)?;
    value["restart"] = serde_json::json!("on_failure");
    Valid::create(serde_json::from_value::<Spec>(value)?)?;
    Ok(())
}

fn labelled(cpu: usize, labels: &str, taints: &str) -> Result<Candidate> {
    let mut worker = candidate(cpu);
    if let Some(scheduling) = &mut worker.report.scheduling {
        scheduling.labels = labels.parse()?;
        scheduling.taints = taints.parse()?;
    }
    Ok(worker)
}

// Creates an instance under `rules` among `workers`: its worker, or the
// refusal that queues it.
fn place_with(
    store: &mut ControllerStore,
    request: RequestId,
    name: &str,
    rules: &Rules,
    workers: &[Candidate],
) -> Result<std::result::Result<NodeId, Refusal>> {
    let (run, mut spec) = input(name)?;
    spec.placement = rules.clone();
    match store.create_instance(NewInstance::new(request, spec).run(run).scheduled(workers)) {
        Ok(creation) => Ok(Ok(creation.instance.worker.ok_or("placed locally")?)),
        Err(StoreError::Unplaced(refusal)) => Ok(Err(*refusal)),
        Err(error) => Err(error.into()),
    }
}

fn pinned(worker: &Candidate) -> Candidate {
    Candidate {
        node: worker.node,
        report: worker.report.clone(),
    }
}

// Deploys a cluster service with `fields` added to a small one, and returns
// it with the rules its replicas are placed with.
fn deploy(store: &mut ControllerStore, fields: serde_json::Value) -> Result<(Workload, Rules)> {
    let mut value = serde_json::json!({"kind": "service", "image": "test", "egress": "none"});
    if let (Some(value), Some(fields)) = (value.as_object_mut(), fields.as_object()) {
        value.extend(fields.clone());
    }
    let declaration: Spec = serde_json::from_value(value)?;
    let Placement::Cluster(rules) = declaration.template.placement.clone() else {
        return Err("a cluster workload".into());
    };
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(declaration)?,
        UnixMillis::now(),
    )?;
    Ok((workload, rules))
}

#[test]
fn test_rules_require_labels_and_taints_the_instance_tolerates() -> Result {
    let mut store = testing::store()?;
    let workers = [
        labelled(4, "zone=a", "")?,
        labelled(4, "zone=b,pool=x", "pool=x")?,
    ];
    let place = |store: &mut ControllerStore, name: &str, rules: &Rules| {
        place_with(store, RequestId::new(), name, rules, &workers)
    };
    assert_eq!(
        place(&mut store, "any", &Rules::default())?,
        Ok(workers[0].node)
    );
    let pool: Rules = serde_json::from_value(serde_json::json!({"labels": {"zone": "b"}}))?;
    let refused = place(&mut store, "pool", &pool)?.err().ok_or("placed")?;
    assert_eq!(
        refused.workers,
        vec![
            WorkerRejection {
                node: workers[1].node,
                rejection: Rejection::Taint,
            },
            WorkerRejection {
                node: workers[0].node,
                rejection: Rejection::Labels,
            },
        ]
    );
    assert!(refused.to_string().contains("does not tolerate"));
    let tolerant: Rules = serde_json::from_value(serde_json::json!({
        "labels": {"zone": "b"}, "tolerate": {"pool": "x"}
    }))?;
    assert_eq!(
        place(&mut store, "tolerant", &tolerant)?,
        Ok(workers[1].node)
    );
    Ok(())
}

#[test]
fn test_preferences_rank_before_spread_and_spread_before_siblings() -> Result {
    let workers = [
        labelled(8, "zone=a,disk=ssd", "")?,
        labelled(8, "zone=a", "")?,
        labelled(8, "zone=b", "")?,
    ];
    let fields = serde_json::json!({
        "name": "spread", "replicas": 4,
        "placement": {"mode": "cluster", "spread": "zone", "max_per_worker": 2}
    });
    let mut store = testing::store()?;
    let (workload, spread) = deploy(&mut store, fields.clone())?;
    let first = [pinned(&workers[0])];
    let mut placed = Vec::new();
    for (index, replica) in workload.replicas.iter().enumerate() {
        let candidates = if index == 0 { &first[..] } else { &workers[..] };
        let name = format!("spread-{index}");
        placed.push(place_with(
            &mut store,
            replica.run_request,
            &name,
            &spread,
            candidates,
        )?);
    }
    // Zone b holds none, then each zone one, where the worker without a
    // replica goes first, then zone b holds fewer.
    let expected = [0, 2, 1, 2].map(|index| Ok(workers[index].node));
    assert_eq!(placed, expected);

    // A preference outweighs the spread, and `max_per_worker` caps it.
    let mut preferring = spread;
    preferring.prefer = vec![Preference {
        labels: "disk=ssd".parse()?,
        weight: 10,
    }];
    let mut store = testing::store()?;
    let (workload, _) = deploy(&mut store, fields)?;
    let mut placed = Vec::new();
    for (index, replica) in workload.replicas.iter().enumerate() {
        let name = format!("prefer-{index}");
        placed.push(place_with(
            &mut store,
            replica.run_request,
            &name,
            &preferring,
            &workers,
        )?);
    }
    assert_eq!(placed[0], Ok(workers[0].node));
    assert_eq!(placed[1], Ok(workers[0].node));
    assert!(matches!(placed[2], Ok(node) if node != workers[0].node));
    Ok(())
}

#[test]
fn test_max_per_worker_and_avoid_refuse_workers_by_name() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(8), candidate(8)];
    let (cache, rules) = deploy(
        &mut store,
        serde_json::json!({"name": "cache", "replicas": 3, "placement": {"mode": "cluster"}}),
    )?;
    let first = [pinned(&workers[0])];
    let request = cache.replicas[0].run_request;
    assert_eq!(
        place_with(&mut store, request, "cache-0", &rules, &first)?,
        Ok(workers[0].node)
    );
    let (web, rules) = deploy(
        &mut store,
        serde_json::json!({
            "name": "web", "replicas": 3,
            "placement": {"mode": "cluster", "avoid": ["cache"], "max_per_worker": 1}
        }),
    )?;
    let request = web.replicas[0].run_request;
    assert_eq!(
        place_with(&mut store, request, "web-0", &rules, &workers)?,
        Ok(workers[1].node)
    );
    let request = web.replicas[1].run_request;
    let refused = place_with(&mut store, request, "web-1", &rules, &workers)?
        .err()
        .ok_or("placed")?;
    let mut rejections: Vec<_> = refused
        .workers
        .iter()
        .map(|worker| worker.rejection)
        .collect();
    rejections.sort();
    assert_eq!(
        rejections,
        vec![Rejection::MaxPerWorker, Rejection::Avoided]
    );
    Ok(())
}

// Places the first replica of `batch` at priority 10 among `workers` and
// binds it.
fn bind_batch(
    store: &mut ControllerStore,
    batch: &Workload,
    workers: &[Candidate],
) -> Result<Instance> {
    let (run, mut spec) = input("batch-0")?;
    spec.priority = 10.try_into()?;
    let victim = store
        .create_instance(
            NewInstance::new(batch.replicas[0].run_request, spec)
                .run(run)
                .scheduled(workers),
        )?
        .instance;
    store.observe_replica(
        batch.id,
        batch.replicas[0].id,
        &State::Pending,
        State::Bound {
            instance: victim.id,
        },
        UnixMillis::now(),
    )?;
    Ok(victim)
}

#[test]
fn test_preemption_retires_a_lower_replica_and_holds_its_worker() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(1)];
    let (batch, _) = deploy(
        &mut store,
        serde_json::json!({"name": "batch", "priority": 10, "placement": {"mode": "cluster"}}),
    )?;
    let victim = bind_batch(&mut store, &batch, &workers)?;
    let urgent = |name: &str, priority: u8| -> Result<(NamedCreation, InstanceSpec)> {
        let (run, mut spec) = input(name)?;
        spec.priority = priority.try_into()?;
        Ok((run, spec))
    };

    // An equal priority waits; a higher one preempts the replica, which its
    // workload retires and replaces.
    let (run, spec) = urgent("equal", 10)?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert_eq!(store.find_workload("batch")?.replicas.len(), 1);
    let request = RequestId::new();
    let (run, spec) = urgent("urgent", 90)?;
    let create = |store: &mut ControllerStore| {
        store.create_instance(
            NewInstance::new(request, spec.clone())
                .run(run.clone())
                .scheduled(&workers),
        )
    };
    assert!(matches!(create(&mut store), Err(StoreError::Unplaced(_))));
    let replicas = store.find_workload("batch")?.replicas;
    assert_eq!(replicas.len(), 2);
    assert!(matches!(replicas[0].state, State::Retiring { .. }));
    assert!(matches!(replicas[1].state, State::Pending));

    // The held worker refuses another higher priority instance while the
    // victim stops, and takes the preemptor once it is gone.
    let (other, other_spec) = urgent("other", 90)?;
    let refused = store.create_instance(
        NewInstance::new(RequestId::new(), other_spec)
            .run(other)
            .scheduled(&workers),
    );
    assert!(matches!(refused, Err(StoreError::Unplaced(_))));
    assert_eq!(store.find_workload("batch")?.replicas.len(), 2);
    store.observe_instance(
        victim.id,
        victim.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(victim.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(victim.id, victim.attempt, ObservedState::Removed)?;
    assert_eq!(create(&mut store)?.instance.worker, Some(workers[0].node));
    Ok(())
}

#[test]
fn test_preemption_spares_a_replica_its_disruption_budget_keeps() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(1)];
    let (batch, _) = deploy(
        &mut store,
        serde_json::json!({
            "name": "batch", "priority": 10, "placement": {"mode": "cluster"},
            "disruption": {"min_ready": 1},
        }),
    )?;
    let victim = bind_batch(&mut store, &batch, &workers)?;
    store.observe_instance(
        victim.id,
        victim.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;

    let (run, mut spec) = input("urgent")?;
    spec.priority = 90.try_into()?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    let replicas = store.find_workload("batch")?.replicas;
    assert_eq!(replicas.len(), 1);
    assert!(matches!(replicas[0].state, State::Bound { .. }));
    Ok(())
}

#[test]
fn test_preemption_never_picks_a_system_replica() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(1)];
    let (batch, _) = deploy(
        &mut store,
        serde_json::json!({"name": "batch", "priority": 10, "placement": {"mode": "cluster"}}),
    )?;
    bind_batch(&mut store, &batch, &workers)?;
    // Deploying a system workload needs enrolled workers, so the replica
    // becomes one of a system workload in place.
    let tx = store.connection.write()?;
    tx.execute(
        "UPDATE workloads SET record = json_set(record, '$.system', json('true'))",
        [],
    )?;
    tx.commit()?;
    assert!(store.find_workload("batch")?.system);

    let (run, mut spec) = input("urgent")?;
    spec.priority = 90.try_into()?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    let replicas = store.find_workload("batch")?.replicas;
    assert_eq!(replicas.len(), 1);
    assert!(matches!(replicas[0].state, State::Bound { .. }));
    Ok(())
}

#[test]
fn test_preemption_stops_a_bare_instance_only_when_it_is_preemptible() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(2)];
    for (name, preemptible) in [("steady", false), ("spare", true)] {
        let (run, mut spec) = input(name)?;
        spec.priority = 0.try_into()?;
        spec.preemptible = preemptible;
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers),
        )?;
    }
    let (run, mut spec) = input("urgent")?;
    spec.priority = 100.try_into()?;
    assert!(matches!(
        store.create_instance(
            NewInstance::new(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert_eq!(
        store.find_instance("steady")?.desired,
        DesiredState::Running
    );
    assert_eq!(store.find_instance("spare")?.desired, DesiredState::Stopped);
    Ok(())
}
