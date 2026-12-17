use capsid_core::testing::Result;
use capsid_model::{
    DesiredState, InstanceSpec, NodeId, OperationKind, VolumeMount,
    checkpoint::{self, Checkpoint},
    drain::{self, DrainRequest},
    project,
    restart::Policy,
    time::UnixMillis,
    volume,
};

use crate::{
    NewInstance, Placement,
    controller::relocations::*,
    scope::Scope,
    testing::{self, new_instance, spec},
};

fn running_on(store: &mut ControllerStore, node: NodeId, name: &str) -> Result<Instance> {
    running(store, node, spec(name))
}

fn running(store: &mut ControllerStore, node: NodeId, spec: InstanceSpec) -> Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        ..spec
    };
    let instance = store
        .create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..new_instance(RequestId::new(), spec)
        })?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;
    Ok(store.find_instance(instance.id)?)
}

fn captured(store: &mut ControllerStore, record: &Relocation) -> Result<Checkpoint> {
    let id = record
        .checkpoint
        .ok_or("a checkpoint move has a checkpoint")?;
    let mut checkpoint = store.find_checkpoint(id)?;
    checkpoint.state = checkpoint::State::Captured;
    store.observe_checkpoint(&checkpoint)?;
    store.observe_instance(
        checkpoint.instance,
        checkpoint.source_attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    checkpoint.state = checkpoint::State::Ready;
    store.observe_checkpoint(&checkpoint)?;
    Ok(checkpoint)
}

fn replacement(
    store: &mut ControllerStore,
    record: &Relocation,
    checkpoint: &Checkpoint,
    node: NodeId,
) -> Result<Instance> {
    let source = store.find_instance(record.instance)?;
    Ok(store
        .create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..new_instance(record.replacement_request, source.spec.clone())
                .fork(checkpoint.id)
                .replaces(source.id)
        })?
        .instance)
}

#[test]
fn test_a_move_checkpoints_the_source_and_hands_its_name_to_the_replacement() -> Result {
    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let source = running_on(&mut store, from, "session")?;
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(to),
        force: false,
    };
    let record = store.create_relocation("session", &request, None)?;
    assert_eq!(store.create_relocation("session", &request, None)?, record);
    assert_eq!(
        store.find_instance("session")?.desired,
        DesiredState::Stopped
    );
    assert!(
        store
            .create_relocation(
                "session",
                &MoveRequest {
                    request_id: RequestId::new(),
                    node: None,
                    force: false,
                },
                None,
            )
            .is_err()
    );

    let checkpoint = captured(&mut store, &record)?;
    let moved = replacement(&mut store, &record, &checkpoint, to)?;
    assert_eq!(
        replacement(&mut store, &record, &checkpoint, to)?.id,
        moved.id
    );
    assert_eq!(store.find_instance("session")?.id, moved.id);
    assert_eq!(store.find_instance(source.id)?.replaced_by, Some(moved.id));
    // The replacement reads the checkpoint from its holder; nothing is
    // exported.
    assert_eq!(
        store
            .find_checkpoint(checkpoint.id.to_string().as_str())?
            .export,
        None
    );
    assert!(
        store
            .reclaim_relocated_name(&Relocation {
                replacement: Some(moved.id),
                ..record.clone()
            })
            .is_err()
    );
    Ok(())
}

#[test]
fn test_a_reverted_move_gives_the_source_its_name_back_after_the_replacement_is_removed() -> Result
{
    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let source = running_on(&mut store, from, "session")?;
    let record = store.create_relocation(
        "session",
        &MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        },
        None,
    )?;
    let checkpoint = captured(&mut store, &record)?;
    let moved = replacement(&mut store, &record, &checkpoint, to)?;
    let record = Relocation {
        replacement: Some(moved.id),
        ..record
    };
    assert!(store.reclaim_relocated_name(&record).is_err());
    store.request_operation(moved.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        moved.id,
        moved.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    store.request_operation(moved.id, RequestId::new(), OperationKind::Remove)?;
    store.observe_instance(moved.id, moved.attempt, ObservedState::Removed)?;
    let back = store.reclaim_relocated_name(&record)?;
    assert_eq!(back.id, source.id);
    assert_eq!(store.find_instance("session")?.id, source.id);
    Ok(())
}

#[test]
fn test_a_drain_moves_a_standalone_sandbox_once() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let source = running_on(&mut store, node, "session")?;
    assert_eq!(store.drain_moves()?, []);
    let drain = RequestId::new();
    store.drain_node(
        node,
        DrainRequest {
            request_id: drain,
            timeout_ms: 60_000,
        },
        UnixMillis::now(),
    )?;
    let moves = store.drain_moves()?;
    assert_eq!(moves.len(), 1);
    assert_eq!(moves[0].0, drain);
    assert_eq!(moves[0].1.id, source.id);

    let record = store.create_relocation(
        source.id.to_string(),
        &MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        },
        Some(drain),
    )?;
    assert_eq!(store.drain_moves()?, []);
    let checkpoint = captured(&mut store, &record)?;
    replacement(&mut store, &record, &checkpoint, NodeId::new())?;
    let inspection = store.node_drain(node, UnixMillis::now())?;
    assert!(matches!(
        inspection.blockers[..],
        [drain::Blocker::Moving { instance }] if instance == source.id
    ));
    let mut failed = record.clone();
    failed.state = State::Failed {
        reason: "no worker".into(),
    };
    assert!(store.advance_relocation(&record, &failed)?);
    assert_eq!(store.drain_moves()?, []);
    Ok(())
}

#[test]
fn test_a_pinned_sandbox_moves_only_to_a_named_worker() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let mut pinned = spec("session");
    pinned.placement.node = Some(node);
    let source = running(&mut store, node, pinned)?;
    store.drain_node(
        node,
        DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        },
        UnixMillis::now(),
    )?;
    assert_eq!(store.drain_moves()?, []);
    let inspection = store.node_drain(node, UnixMillis::now())?;
    assert_eq!(inspection.phase, drain::Phase::Blocked);
    assert!(matches!(
        inspection.blockers[..],
        [drain::Blocker::Pinned { instance }] if instance == source.id
    ));

    let mut request = MoveRequest {
        request_id: RequestId::new(),
        node: None,
        force: false,
    };
    assert!(matches!(
        store.create_relocation(source.id.to_string(), &request, None),
        Err(error) if error.to_string().contains("--node")
    ));
    request.node = Some(NodeId::new());
    store.create_relocation(source.id.to_string(), &request, None)?;
    Ok(())
}

#[test]
fn test_a_sandbox_with_a_volume_stops_and_moves_the_volume_with_it() -> Result {
    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let volume = store.create_volume(
        RequestId::new(),
        capsid_model::Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: testing::valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        from,
    )?;
    store.observe_volume(volume.id, volume::State::Ready)?;
    let volume = store.find_volume(volume.id)?;
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        mounts: vec![VolumeMount {
            volume: volume.id,
            target: "/data".into(),
            read_only: false,
        }],
        ..spec("session")
    };
    let source = store
        .create_instance(NewInstance {
            placement: Placement::Worker(from),
            ..new_instance(RequestId::new(), spec)
        })?
        .instance;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
            sidecars: Vec::new(),
        },
    )?;

    let record = store.create_relocation(
        "session",
        &MoveRequest {
            request_id: RequestId::new(),
            node: Some(to),
            force: false,
        },
        None,
    )?;
    assert_eq!(record.state, State::Stopping);
    assert_eq!(record.checkpoint, None);
    assert_eq!(record.volumes.len(), 1);
    assert_eq!(record.volumes[0].from, volume.id);
    assert_eq!(
        store.find_instance("session")?.desired,
        DesiredState::Running
    );
    assert!(!store.volume_movable(&volume, Some(source.id))?);
    assert!(!store.volume_movable(&volume, None)?);

    store.request_operation(source.id, RequestId::new(), OperationKind::Stop)?;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Stopped { outcome: None },
    )?;
    assert!(store.volume_movable(&volume, Some(source.id))?);
    assert!(!store.volume_movable(&volume, None)?);
    let request = MoveRequest {
        request_id: record.volumes[0].request_id,
        node: Some(to),
        force: false,
    };
    let new = store.move_volume("data", &request, to, Some(source.id))?;
    store.observe_volume(new.id, volume::State::Ready)?;

    let mut spec = store.find_instance(source.id)?.spec;
    spec.mounts[0].volume = new.id;
    let moved = store
        .create_instance(NewInstance {
            placement: Placement::Worker(to),
            ..new_instance(record.replacement_request, spec).replaces(source.id)
        })?
        .instance;
    assert_eq!(store.find_instance("session")?.id, moved.id);
    assert_eq!(moved.spec.mounts[0].volume, new.id);
    Ok(())
}

#[test]
fn test_a_sandbox_with_volumes_on_a_lost_worker_recovers_through_one_cold_move() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let data = store.create_volume(
        RequestId::new(),
        capsid_model::Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: testing::valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        node,
    )?;
    store.observe_volume(data.id, volume::State::Ready)?;
    let spec = InstanceSpec {
        restart: Policy::UnlessStopped,
        mounts: vec![VolumeMount {
            volume: data.id,
            target: "/data".into(),
            read_only: false,
        }],
        ..spec("stateful")
    };
    let instance = store
        .create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..new_instance(RequestId::new(), spec)
        })?
        .instance;
    assert_eq!(store.recovery_moves()?, []);

    store.forget_worker(node, RequestId::new(), UnixMillis::from_ms(1))?;
    let found = store.recovery_moves()?;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, instance.id);
    let record = store.create_relocation(
        "stateful",
        &MoveRequest {
            request_id: RequestId::new(),
            node: None,
            force: false,
        },
        None,
    )?;
    assert_eq!(record.state, State::Stopping);
    assert_eq!(record.checkpoint, None);
    assert_eq!(record.volumes.len(), 1);
    assert_eq!(store.recovery_moves()?, []);
    Ok(())
}

#[test]
fn test_a_move_passes_at_the_project_quota() -> Result {
    let mut store = testing::store()?;
    let team = testing::limited_project(
        &mut store,
        "team-a",
        vec![
            (project::Limit::Instances, Some(1)),
            (project::Limit::SnapshotMib, Some(1)),
        ],
    )?;
    store.set_scope(Scope::Project(team.id));
    let (from, to) = (NodeId::new(), NodeId::new());
    running_on(&mut store, from, "session")?;
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(to),
        force: false,
    };
    let record = store.create_relocation("session", &request, None)?;
    let checkpoint = captured(&mut store, &record)?;
    let moved = replacement(&mut store, &record, &checkpoint, to)?;
    assert_eq!(store.find_instance("session")?.id, moved.id);
    Ok(())
}
