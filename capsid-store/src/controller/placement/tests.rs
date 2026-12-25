use std::collections::{BTreeMap, BTreeSet};

use capsid_authority::Authority;
use capsid_core::{Category, testing::Result};
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, NamedCreation, ObservedState, OperationKind, RunSpec, Runtime, Valid,
    cluster::Labels,
    drain::DrainRequest,
    gpu,
    testing::gpu,
    time::UnixMillis,
    workload::{Spec, Workload},
};

use crate::{
    ControllerStore,
    controller::placement::*,
    testing::{self, new_instance, valid_name},
};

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

fn candidate(cpus: usize) -> Candidate {
    let mut worker = testing::small_candidate(NodeId::new(), cpus);
    worker.marks.labels = Labels::try_from(BTreeMap::from([("zone".into(), "a".into())]))
        .unwrap_or_else(|error| panic!("invalid test labels: {error}"));
    worker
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
