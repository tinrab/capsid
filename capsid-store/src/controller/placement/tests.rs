use std::{
    collections::{BTreeMap, BTreeSet},
    fs, result, slice,
};

use capsid_authority::Authority;
use capsid_core::{Category, len_u64, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, EgressPolicy, NamedCreation, NetworkId, ObservedState, OperationKind,
    PreparationId, RunSpec, Runtime, RuntimeMode, Valid, VolumeId,
    cluster::Labels,
    drain::DrainRequest,
    gpu,
    job::{self, Outcome, group},
    placement::{GpuRoom, Preference, Refusal, Rejection, Resource as Shortage, WorkerRejection},
    private_network::Attachment,
    run::RunSource,
    testing::gpu,
    time::{BootId, UnixMillis},
    versions,
    workload::{Spec, Workload},
};
use capsid_placement::{
    covers, labels_match,
    node::{Capability, Capacity, Ingress, Report, Scheduling},
    reservation::Reservations,
};

use crate::{
    ControllerStore,
    controller::placement::*,
    testing::{self, new_instance, valid_name},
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
    store.begin_run(
        request,
        named.run.clone(),
        source.clone(),
        UnixMillis::now(),
    )?;
    for _ in 0..2 {
        assert!(matches!(
            store.create_instance(
                new_instance(request, spec.clone())
                    .run(named.clone())
                    .targeted(target, &candidates)
            ),
            Err(StoreError::Unplaced(_))
        ));
        assert_eq!(store.list_instances()?, []);
        drop(store);
        store = ControllerStore::open(&Authority::isolated(&path)?)?;
        let intent = store.get_run_intent(request)?.ok_or("lost queued target")?;
        assert_eq!(intent.source, source);
    }
    candidates[0].report.capacity.vcpus = 1;
    let created = store.create_instance(
        new_instance(request, spec.clone())
            .run(named.clone())
            .targeted(target, &candidates),
    )?;
    assert_eq!(created.instance.worker, target);
    let replay = store.create_instance(
        new_instance(request, spec.clone())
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
            new_instance(request, spec)
                .run(named)
                .targeted(alternative, &[])),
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
            new_instance(RequestId::new(), spec)
                .run(named)
                .targeted(target.node, slice::from_ref(&target))),
        Err(ref error) if error.is_not_found()
    ));
    assert_eq!(store.list_instances()?, []);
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
            new_instance(request, spec)
                .run(named)
                .scheduled(slice::from_ref(&worker))
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert_eq!(store.list_instances()?, []);
    worker.report.peer_network = None;
    let (named, spec) = input("peer-budget")?;
    let created = store.create_instance(
        new_instance(request, spec)
            .run(named)
            .scheduled(slice::from_ref(&worker)),
    )?;
    assert_eq!(created.instance.worker, worker.node);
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
        Valid::create(group::Spec {
            name: valid_name("batch"),
            concurrency: 1.try_into()?,
        })?,
        UnixMillis::now(),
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
    let now = UnixMillis::now();
    store.reconcile_job_groups(
        &[Observation {
            member,
            run: run.clone(),
            instance: None,
            terminated: true,
        }],
        now,
    )?;
    let replica = workload.job_replica().ok_or("missing replica")?;
    let (named, spec) = input("first")?;
    let mut worker = candidate(1);
    worker.report.capacity.memory_total_mib = 800;
    worker.report.capacity.memory_available_mib = 800;
    let creation = store.create_instance(
        new_instance(replica.run_request, spec)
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
        UnixMillis::now(),
    )?;
    let mut finished = run.clone();
    finished.attempts = 1;
    finished.state = job::State::Finished {
        result: Outcome::Exited {
            attempt: creation.instance.attempt,
            outcome: capsid_protocol::ExitOutcome::Code(0),
        },
    };
    store.observe_job(&run, &finished, UnixMillis::now())?;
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
        now,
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
        now,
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
    let state = StateRoot::new(root.path());
    let _store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let connection = Connection::open(state.controller_db())?;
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
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::now(),
    )?;
    let (input, spec) = input("placed")?;
    let request = RequestId::new();
    let selected = store.create_instance(
        new_instance(request, spec.clone())
            .run(input.clone())
            .scheduled(&workers),
    )?;
    assert_eq!(selected.instance.worker, workers[1].node);
    store.drain_node(
        workers[1].node,
        Valid::create(DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        })?,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .create_instance(new_instance(request, spec).run(input).scheduled(&workers))?
            .instance
            .id,
        selected.instance.id
    );
    let (input, spec) = self::input("waiting")?;
    let blocked = RequestId::new();
    assert!(matches!(
        store.create_instance(
            new_instance(blocked, spec.clone())
                .run(input.clone())
                .scheduled(&workers)
        ),
        Err(StoreError::Unplaced(_))
    ));
    assert!(store.get_creation(blocked)?.is_none());
    store.resume_node(workers[0].node, RequestId::new(), UnixMillis::now())?;
    assert_eq!(
        store
            .create_instance(new_instance(blocked, spec).run(input).scheduled(&workers))?
            .instance
            .worker,
        workers[0].node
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
    let volume = store.create_volume(
        RequestId::new(),
        Valid::create(volume_spec.clone())?,
        workers[0].node,
        UnixMillis::now(),
    )?;
    let connection = Connection::open(&path)?;
    let (_, mut spec) = input("volume-placement")?;
    spec.mounts = vec![VolumeMount {
        volume: volume.id,
        target: "/data".into(),
        read_only: false,
    }];
    assert!(select_worker(&connection, RequestId::new(), &spec, &workers).is_err());
    store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
    assert_eq!(
        select_worker(&connection, RequestId::new(), &spec, &workers)?,
        workers[0].node
    );
    assert!(matches!(
        select_worker(&connection, RequestId::new(), &spec, &workers[1..]),
        Err(StoreError::Unplaced(_))
    ));
    let second = store.create_volume(
        RequestId::new(),
        Valid::create(volume::Spec {
            name: valid_name("other"),
            ..volume_spec
        })?,
        workers[1].node,
        UnixMillis::now(),
    )?;
    store.observe_volume(second.id, volume::State::Ready, UnixMillis::now())?;
    spec.mounts.push(VolumeMount {
        volume: second.id,
        target: "/other".into(),
        read_only: true,
    });
    assert!(matches!(
        select_worker(&connection, RequestId::new(), &spec, &workers),
        Err(ref error) if error.category() == Category::Conflict
    ));
    Ok(())
}

#[test]
fn test_published_services_require_an_active_data_route_with_the_supported_protocol() -> Result {
    let root = tempfile::tempdir()?;
    let state = StateRoot::new(root.path());
    let mut store = ControllerStore::open(&Authority::isolated(&state.controller_db())?)?;
    let (workload, _) = deploy(
        &mut store,
        serde_json::json!({"name": "published", "published_ports": ["127.0.0.1:18080:8080"]}),
    )?;
    let request = workload.replicas[0].run_request;
    let connection = Connection::open(state.controller_db())?;
    let (_, mut spec) = input("published")?;
    spec.published_ports = vec!["127.0.0.1:18080:8080".parse()?];
    let mut worker = candidate(2);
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
            edge: None,
            edge_tls: None,
            edge_addresses: None,
            ingress: None,
            capabilities: [Capability::Volumes, Capability::Execution].into(),
            id: node,
            execution_error: None,
            boot_id: BootId::new(),
            architecture: "x86_64".into(),
            operating_system: "linux".into(),
            runtimes: BTreeSet::from([Runtime::Firecracker]),
            guest_assets: None,
            mode: RuntimeMode::Confined,
            settled_at: Default::default(),
            scheduling: Some(Scheduling {
                labels: Labels::try_from(BTreeMap::from([("zone".into(), "a".into())]))
                    .unwrap_or_else(|error| panic!("invalid test labels: {error}")),
                taints: Labels::default(),
                public_egress: false,
                overhead_mib: 128,
                public_egress_mib: 256,
                gpu_headroom_percent: 0,
            }),
            capacity: Capacity {
                logical_cpus: cpu,
                vcpus: len_u64(cpu),
                memory_total_mib: 4096,
                memory_available_mib: 4096,
                storage_total_bytes: 8 << 30,
                storage_available_bytes: 8 << 30,
                checkpoint_total_bytes: 1 << 40,
                checkpoint_free_bytes: 1 << 40,
                gpus: Vec::new(),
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
        new_instance(request, spec.clone())
            .run(run.clone())
            .scheduled(&candidates),
    )?;
    let (other, second) = input("second")?;
    assert!(matches!(
        store.create_instance(
            new_instance(RequestId::new(), second.clone())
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
            .create_instance(new_instance(request, spec).run(run).scheduled(&[]))?
            .instance
            .id,
        first.instance.id
    );
    assert!(matches!(
        store.create_instance(
            new_instance(RequestId::new(), second)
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
            new_instance(RequestId::new(), spec)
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
        UnixMillis::now(),
    )?;
    let (waiting, pending) = input("uncertain")?;
    assert!(
        store
            .create_instance(
                new_instance(RequestId::new(), pending)
                    .run(waiting)
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    let (run, spec) = input("second")?;
    assert!(
        store
            .create_instance(
                new_instance(RequestId::new(), spec.clone())
                    .run(run.clone())
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    assert_eq!(store.find_instance("first")?.desired, DesiredState::Absent);
    assert!(
        store
            .create_instance(
                new_instance(RequestId::new(), spec.clone())
                    .run(run.clone())
                    .scheduled(&candidates)
            )
            .is_err()
    );
    store.observe_instance(
        first.id,
        first.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    assert_eq!(
        store
            .create_instance(
                new_instance(RequestId::new(), spec)
                    .run(run)
                    .scheduled(&candidates)
            )?
            .instance
            .worker,
        candidates[0].node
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
            "cpu" => worker.report.capacity.vcpus = 0,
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
                    new_instance(RequestId::new(), requested)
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
fn test_the_host_runtime_needs_no_worker_that_gives_guests_a_network() -> Result {
    let (_, mut spec) = input("first")?;
    spec.egress = EgressPolicy::Public;
    let mut worker = candidate(1);
    worker.report.runtimes.insert(Runtime::Host);
    let none = Labels::default();
    let covered = |spec: &InstanceSpec| covers(&worker, &spec.into(), &none, &none);
    assert_eq!(covered(&spec), Err(Rejection::PublicEgress));
    spec.runtime = Runtime::Host;
    assert_eq!(covered(&spec), Ok(()));
    Ok(())
}

#[test]
fn test_blocked_placement_separates_capacity_waits_from_missing_capabilities() -> Result {
    let refusal = |requested: &InstanceSpec, workers: &[Candidate]| -> Result<Refusal> {
        let mut store = testing::store()?;
        let (mut run, _) = input("blocked")?;
        run.run.launch.egress = requested.egress;
        match store.create_instance(
            new_instance(RequestId::new(), requested.clone())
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
        worker.report.capacity.vcpus = 0;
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
                gpus: Vec::new()
            },
            WorkerRejection {
                node: nodes.0,
                rejection: Rejection::Execution,
                gpus: Vec::new()
            },
        ]
    );
    assert!(blocked(&public, &[candidate(1)])?.contains("public egress"));
    let mut gvisor = spec.clone();
    gvisor.runtime = Runtime::Gvisor;
    assert!(blocked(&gvisor, &[candidate(1)])?.contains("instance's runtime"));
    let mut docker = spec.clone();
    docker.runtime = Runtime::Docker;
    let mut with_request = docker.clone();
    with_request.resources.gpu = Some("any".parse()?);
    let docker_worker = || {
        let mut worker = candidate(1);
        worker.report.runtimes.insert(Runtime::Docker);
        worker
    };
    assert!(blocked(&with_request, &[docker_worker()])?.contains("enough GPUs"));
    let mut with_gpu = docker_worker();
    with_gpu.report.capacity.gpus = vec![gpu("one", "l4-24gb")];
    with_gpu.report.capacity.vcpus = 0;
    assert!(blocked(&with_request, &[with_gpu])?.contains("waiting for capacity"));
    let mut capable = full();
    capable.report.runtimes.insert(Runtime::Gvisor);
    assert!(blocked(&gvisor, &[capable])?.contains("waiting for capacity"));
    assert!(blocked(&spec, &[])?.contains("no worker is online"));
    Ok(())
}

#[test]
fn test_runs_go_where_their_image_is_until_they_would_share_cpus() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(2), candidate(2)];
    let mut place = |name: &str, image: char| -> Result<NodeId> {
        let (run, mut spec) = input(name)?;
        spec.image = testing::image_id(image);
        let creation = store.create_instance(
            new_instance(RequestId::new(), spec)
                .run(run)
                .scheduled(&candidates),
        )?;
        Ok(creation.instance.worker)
    };
    let first = place("first", 'a')?;
    let other = place("other", 'b')?;
    assert_ne!(other, first);
    assert_eq!(place("second", 'a')?, first);
    assert_eq!(place("third", 'a')?, other);
    Ok(())
}

#[test]
fn test_a_worker_promises_more_vcpus_than_it_has_and_keeps_memory() -> Result {
    let mut store = testing::store()?;
    let mut worker = candidate(1);
    worker.report.capacity.vcpus = 2;
    let place = |store: &mut ControllerStore,
                 name: &str,
                 memory_mib: u32|
     -> Result<capsid_database::Result<Instance>> {
        let (mut run, mut spec) = input(name)?;
        spec.resources.memory_mib = memory_mib;
        run.run.launch.resources = spec.resources.clone();
        Ok(store
            .create_instance(
                new_instance(RequestId::new(), spec)
                    .run(run)
                    .scheduled(slice::from_ref(&worker)),
            )
            .map(|creation| creation.instance))
    };
    let short = |result, resource| {
        matches!(
            result,
            Err(StoreError::Unplaced(ref refusal))
                if refusal.workers[0].rejection == Rejection::Capacity { resource }
        )
    };
    let first = place(&mut store, "first", 128)??;
    assert!(short(place(&mut store, "large", 8192)?, Shortage::Memory));
    place(&mut store, "second", 128)??;
    assert!(short(place(&mut store, "third", 128)?, Shortage::Cpu));

    // One that stopped for good gives its CPU and memory back.
    store.request_operation(
        first.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    store.end_attempt(
        &first,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    place(&mut store, "third", 128)??;
    Ok(())
}

#[test]
fn test_a_host_port_is_published_once_on_each_worker() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(4), candidate(4)];
    let mut place = |name: &str, port: &str| -> Result<capsid_database::Result<NodeId>> {
        let (mut run, mut spec) = input(name)?;
        spec.published_ports = vec![port.parse()?];
        run.run.launch.published_ports = spec.published_ports.clone();
        Ok(store
            .create_instance(
                new_instance(RequestId::new(), spec)
                    .run(run)
                    .scheduled(&candidates),
            )
            .map(|creation| creation.instance.worker))
    };
    let first = place("first", "127.0.0.1:8080:80")??;
    let second = place("second", "0.0.0.0:8080:80")??;
    assert_ne!(first, second);
    assert!(matches!(
        place("third", "8080:81")?,
        Err(StoreError::Unplaced(ref refusal))
            if refusal.workers.iter().all(|worker| worker.rejection == Rejection::HostPort)
    ));
    place("fourth", "8081:80")??;
    Ok(())
}

#[test]
fn test_replica_spreading_precedes_lower_total_cpu_usage() -> Result {
    let mut store = testing::store()?;
    let candidates = [candidate(4), candidate(4)];
    let declaration: Spec = serde_json::from_value(serde_json::json!({
        "name":"distributed", "kind":"service", "image":"test", "replicas":2,
        "egress":"none"
    }))?;
    let workload = store.deploy_workload(
        RequestId::new(),
        Valid::create(declaration)?,
        UnixMillis::now(),
    )?;
    let (run, spec) = input("sibling-one")?;
    store.create_instance(
        new_instance(workload.replicas[0].run_request, spec)
            .run(run)
            .scheduled(&candidates[..1]),
    )?;
    for name in ["other-one", "other-two"] {
        let (run, spec) = input(name)?;
        store.create_instance(
            new_instance(RequestId::new(), spec)
                .run(run)
                .on(candidates[1].node),
        )?;
    }
    let (run, spec) = input("sibling-two")?;
    assert_eq!(
        store
            .create_instance(
                new_instance(workload.replicas[1].run_request, spec)
                    .run(run)
                    .scheduled(&candidates)
            )?
            .instance
            .worker,
        candidates[1].node
    );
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
) -> Result<result::Result<NodeId, Refusal>> {
    let (run, mut spec) = input(name)?;
    spec.placement = rules.clone();
    match store.create_instance(new_instance(request, spec).run(run).scheduled(workers)) {
        Ok(creation) => Ok(Ok(creation.instance.worker)),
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

// Deploys a service with `fields` added to a small one, and returns
// it with the rules its replicas are placed with.
fn deploy(store: &mut ControllerStore, fields: serde_json::Value) -> Result<(Workload, Rules)> {
    let mut value = serde_json::json!({"kind": "service", "image": "test", "egress": "none"});
    if let (Some(value), Some(fields)) = (value.as_object_mut(), fields.as_object()) {
        value.extend(fields.clone());
    }
    let declaration: Spec = serde_json::from_value(value)?;
    let rules = declaration.template.launch.placement.clone();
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
                gpus: Vec::new()
            },
            WorkerRejection {
                node: workers[0].node,
                rejection: Rejection::Labels,
                gpus: Vec::new()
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
        "placement": {"spread": "zone", "max_per_worker": 2}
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
        serde_json::json!({"name": "cache", "replicas": 3}),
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
            "placement": {"avoid": ["cache"], "max_per_worker": 1}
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
            new_instance(batch.replicas[0].run_request, spec)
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
        serde_json::json!({"name": "batch", "priority": 10}),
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
            new_instance(RequestId::new(), spec)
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
            new_instance(request, spec.clone())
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
        new_instance(RequestId::new(), other_spec)
            .run(other)
            .scheduled(&workers),
    );
    assert!(matches!(refused, Err(StoreError::Unplaced(_))));
    assert_eq!(store.find_workload("batch")?.replicas.len(), 2);
    store.observe_instance(
        victim.id,
        victim.attempt,
        ObservedState::Stopped { outcome: None },
        UnixMillis::now(),
    )?;
    store.request_operation(
        victim.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    store.observe_instance(
        victim.id,
        victim.attempt,
        ObservedState::Removed,
        UnixMillis::now(),
    )?;
    assert_eq!(create(&mut store)?.instance.worker, workers[0].node);
    Ok(())
}

#[test]
fn test_preemption_spares_a_replica_its_disruption_budget_keeps() -> Result {
    let mut store = testing::store()?;
    let workers = [candidate(1)];
    let (batch, _) = deploy(
        &mut store,
        serde_json::json!({
            "name": "batch", "priority": 10,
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
        UnixMillis::now(),
    )?;

    let (run, mut spec) = input("urgent")?;
    spec.priority = 90.try_into()?;
    assert!(matches!(
        store.create_instance(
            new_instance(RequestId::new(), spec)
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
        serde_json::json!({"name": "batch", "priority": 10}),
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
            new_instance(RequestId::new(), spec)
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
            new_instance(RequestId::new(), spec)
                .run(run)
                .scheduled(&workers),
        )?;
    }
    let (run, mut spec) = input("urgent")?;
    spec.priority = 100.try_into()?;
    assert!(matches!(
        store.create_instance(
            new_instance(RequestId::new(), spec)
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

fn gpu_worker(gpus: &[(&str, &str)]) -> Candidate {
    let mut worker = candidate(8);
    worker.report.runtimes = BTreeSet::from([Runtime::Gvisor, Runtime::Docker]);
    worker.report.capacity.gpus = gpus.iter().map(|(uuid, kind)| gpu(uuid, kind)).collect();
    worker
}

fn place_gpu(
    store: &mut ControllerStore,
    name: &str,
    runtime: Runtime,
    request: &str,
    priority: u8,
    workers: &[Candidate],
) -> Result<Option<Instance>> {
    let (mut run, mut spec) = input(name)?;
    spec.runtime = runtime;
    spec.resources.gpu = Some(request.parse()?);
    spec.priority = priority.try_into()?;
    spec.preemptible = true;
    run.run.launch.runtime = runtime;
    run.run.launch.resources = spec.resources.clone();
    match store.create_instance(
        new_instance(RequestId::new(), spec)
            .run(run)
            .scheduled(workers),
    ) {
        Ok(creation) => Ok(Some(creation.instance)),
        Err(StoreError::Unplaced(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[test]
fn test_gpus_go_by_the_order_of_kinds_and_fill_hosts_that_are_in_use() -> Result {
    let mut store = testing::store()?;
    let workers = [
        gpu_worker(&[("a1", "a100-80gb"), ("a2", "a100-80gb")]),
        gpu_worker(&[
            ("h1", "h100-80gb"),
            ("h2", "h100-80gb"),
            ("h3", "h100-80gb"),
            ("h4", "h100-80gb"),
        ]),
        gpu_worker(&[("h5", "h100-80gb"), ("h6", "h100-80gb")]),
    ];
    let mut place = |name: &str, request: &str| {
        place_gpu(&mut store, name, Runtime::Gvisor, request, 50, &workers)
    };
    let kind = |instance: &Instance| instance.gpu_kind.as_ref().map(ToString::to_string);

    // The smaller host is left with fewer, so the four stay together.
    let first = place("first", "h100-80gb,a100-80gb")?.ok_or("no place for the first")?;
    assert_eq!(first.worker, workers[2].node);
    assert_eq!(kind(&first).as_deref(), Some("h100-80gb"));
    let four = place("four", "h100-80gb:4")?.ok_or("no place for four")?;
    assert_eq!(four.worker, workers[1].node);
    let second = place("second", "h100-80gb,a100-80gb")?.ok_or("no place for the second")?;
    assert_eq!(second.worker, workers[2].node);
    // The kind named first is gone, and both GPUs of a request are alike.
    let pair = place("pair", "h100-80gb,a100-80gb:2")?.ok_or("no place for the pair")?;
    assert_eq!(kind(&pair).as_deref(), Some("a100-80gb"));
    assert!(place("late", "any")?.is_none());
    Ok(())
}

#[test]
fn test_preemption_stops_only_what_gives_its_gpu_back() -> Result {
    for (runtime, gives_back) in [(Runtime::Gvisor, true), (Runtime::Docker, false)] {
        let mut store = testing::store()?;
        let mut workers = [gpu_worker(&[("one", "h100-80gb")])];
        let holder = place_gpu(&mut store, "holder", runtime, "any", 10, &workers)?
            .ok_or("no place for the holder")?;
        // This one has no GPU, so stopping it would help nobody.
        let (run, mut bystander) = input("bystander")?;
        bystander.runtime = Runtime::Gvisor;
        bystander.preemptible = true;
        bystander.priority = 5.try_into()?;
        store.create_instance(
            new_instance(RequestId::new(), bystander)
                .run(run)
                .scheduled(&workers),
        )?;
        workers[0].report.capacity.gpus[0].holder = Some(holder.id);
        assert!(place_gpu(&mut store, "urgent", Runtime::Gvisor, "any", 90, &workers)?.is_none());
        assert_eq!(
            store.find_instance("holder")?.desired == DesiredState::Stopped,
            gives_back
        );
        assert_eq!(
            store.find_instance("bystander")?.desired,
            DesiredState::Running
        );
    }
    Ok(())
}

#[test]
fn test_a_gpu_that_failed_or_that_a_stopped_container_holds_is_not_free() -> Result {
    let mut store = testing::store()?;
    let mut workers = [gpu_worker(&[("one", "h100-80gb"), ("two", "h100-80gb")])];
    workers[0].report.capacity.gpus[0].holder = Some(InstanceId::new());
    workers[0].report.capacity.gpus[1].state = gpu::State::Unhealthy {
        reason: "Reset".to_owned(),
    };
    assert!(place_gpu(&mut store, "first", Runtime::Gvisor, "any", 50, &workers)?.is_none());
    workers[0].report.capacity.gpus[1].state = gpu::State::Ready;
    assert!(place_gpu(&mut store, "first", Runtime::Gvisor, "any", 50, &workers)?.is_some());
    Ok(())
}

#[test]
fn test_work_without_a_gpu_leaves_room_for_the_free_ones() -> Result {
    let mut store = testing::store()?;
    let mut workers = [gpu_worker(&[("one", "h100-80gb"), ("two", "h100-80gb")])];
    let capacity = &mut workers[0].report.capacity;
    capacity.vcpus = 8;
    capacity.memory_total_mib = 1 << 20;
    capacity.memory_available_mib = 1 << 20;
    if let Some(scheduling) = &mut workers[0].report.scheduling {
        scheduling.gpu_headroom_percent = 50;
    }
    let mut place = |name: &str, vcpus: u8, workers: &[Candidate]| -> Result<_> {
        let (run, mut spec) = input(name)?;
        spec.runtime = Runtime::Gvisor;
        spec.resources.vcpus = vcpus;
        let new = new_instance(RequestId::new(), spec).run(run);
        match store.create_instance(new.scheduled(workers)) {
            Ok(_) => Ok(None),
            Err(StoreError::Unplaced(refusal)) => Ok(Some(refusal.workers[0].rejection)),
            Err(error) => Err(error.into()),
        }
    };
    assert_eq!(place("first", 4, &workers)?, None);
    assert_eq!(place("second", 1, &workers)?, Some(Rejection::GpuRoom));
    // With both GPUs out of service, nothing waits for them.
    for gpu in &mut workers[0].report.capacity.gpus {
        gpu.state = gpu::State::Withdrawn {
            reason: "maintenance".to_owned(),
        };
    }
    assert_eq!(place("second", 1, &workers)?, None);
    Ok(())
}

#[test]
fn test_a_refusal_says_what_each_kind_lacked() {
    let worker = |free, usable| WorkerRejection {
        node: NodeId::new(),
        rejection: Rejection::Capacity {
            resource: Shortage::Gpus,
        },
        gpus: vec![
            GpuRoom {
                kind: gpu("one", "h100-80gb").kind,
                usable,
                free,
            },
            GpuRoom {
                kind: gpu("two", "a100-80gb").kind,
                usable: 0,
                free: 0,
            },
        ],
    };
    assert_eq!(
        Refusal::new(vec![worker(1, 4), worker(0, 2)]).to_string(),
        "placement blocked: compatible workers lack free GPUs (h100-80gb: 1 of 6 free, \
         a100-80gb: none); waiting for capacity"
    );
}
