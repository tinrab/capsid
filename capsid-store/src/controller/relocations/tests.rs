use capsid_model::{
    DesiredState, InstanceSpec, NodeId, OperationKind,
    checkpoint::{self, Checkpoint},
    drain::DrainRequest,
    restart::Policy,
};

use crate::controller::relocations::*;
use crate::{
    NewInstance, Placement,
    testing::{self, Result, spec},
};

fn running_on(store: &mut ControllerStore, node: NodeId, name: &str) -> Result<Instance> {
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        ..spec(name)
    };
    let instance = store
        .create_instance(NewInstance {
            placement: Placement::Worker(node),
            ..NewInstance::new(RequestId::new(), spec)
        })?
        .instance;
    store.observe_instance(
        instance.id,
        instance.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;
    Ok(store.find_instance(instance.id)?)
}

fn captured(store: &mut ControllerStore, record: &Relocation) -> Result<Checkpoint> {
    let id = record
        .checkpoint
        .ok_or("a checkpoint move has a checkpoint")?;
    let mut checkpoint = store.find_checkpoint(capsid_model::CheckpointId::from_uuid(id))?;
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
            ..NewInstance::new(record.replacement_request, source.spec.clone())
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
    assert_eq!(
        store
            .find_checkpoint(checkpoint.id.to_string().as_str())?
            .export,
        Some(checkpoint::Export::Requested)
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
    assert!(store.drain_moves()?.is_empty());
    let drain = RequestId::new();
    store.drain_node(
        node,
        DrainRequest {
            request_id: drain,
            timeout_seconds: 60,
        },
        capsid_model::time::UnixMillis::now(),
    )?;
    let moves = store.drain_moves()?;
    assert_eq!(moves.len(), 1);
    assert_eq!(moves[0].0, drain);
    assert_eq!(moves[0].1.id, source.id);

    let record = store.create_relocation(
        &source.id.to_string(),
        &MoveRequest {
            request_id: RequestId::new(),
            node: None,
        },
        Some(drain),
    )?;
    assert!(store.drain_moves()?.is_empty());
    let checkpoint = captured(&mut store, &record)?;
    replacement(&mut store, &record, &checkpoint, NodeId::new())?;
    let inspection = store.node_drain(node, capsid_model::time::UnixMillis::now())?;
    assert!(matches!(
        inspection.blockers[..],
        [capsid_model::drain::Blocker::Moving { instance }] if instance == source.id
    ));
    let mut failed = record.clone();
    failed.state = State::Failed {
        reason: "no worker".into(),
    };
    assert!(store.advance_relocation(&record, &failed)?);
    assert!(store.drain_moves()?.is_empty());
    Ok(())
}

#[test]
fn test_a_sandbox_with_a_volume_stops_and_moves_the_volume_with_it() -> Result {
    let mut store = testing::store()?;
    let (from, to) = (NodeId::new(), NodeId::new());
    let volume = store.create_volume_on(
        RequestId::new(),
        capsid_model::Valid::create(capsid_model::volume::Spec {
            runtime: Default::default(),
            filesystem: capsid_model::volume::Filesystem::Ext4,
            name: testing::valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(from),
    )?;
    store.observe_volume(volume.id, capsid_model::volume::State::Ready)?;
    let volume = store.find_volume(volume.id)?;
    let spec = InstanceSpec {
        argv: vec!["/app/session".into()],
        restart: Policy::UnlessStopped,
        mounts: vec![capsid_model::VolumeMount {
            volume: volume.id,
            target: "/data".into(),
            read_only: false,
        }],
        ..spec("session")
    };
    let source = store
        .create_instance(NewInstance {
            placement: Placement::Worker(from),
            ..NewInstance::new(RequestId::new(), spec)
        })?
        .instance;
    store.observe_instance(
        source.id,
        source.attempt,
        ObservedState::Running {
            application_ready: true,
            readiness: None,
        },
    )?;

    let record = store.create_relocation(
        "session",
        &MoveRequest {
            request_id: RequestId::new(),
            node: Some(to),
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
    };
    let new = store.move_volume("data", &request, to, Some(source.id))?;
    store.observe_volume(new.id, capsid_model::volume::State::Ready)?;

    let mut spec = store.find_instance(source.id)?.spec;
    spec.mounts[0].volume = new.id;
    let moved = store
        .create_instance(NewInstance {
            placement: Placement::Worker(to),
            ..NewInstance::new(record.replacement_request, spec).replaces(source.id)
        })?
        .instance;
    assert_eq!(store.find_instance("session")?.id, moved.id);
    assert_eq!(moved.spec.mounts[0].volume, new.id);
    Ok(())
}

#[test]
fn test_a_sandbox_with_volumes_on_a_lost_worker_recovers_through_one_cold_move() -> Result {
    use capsid_model::{VolumeMount, time::UnixMillis, volume};

    let mut store = testing::store()?;
    let node = NodeId::new();
    let data = store.create_volume_on(
        RequestId::new(),
        capsid_model::Valid::create(volume::Spec {
            runtime: Default::default(),
            filesystem: volume::Filesystem::Ext4,
            name: testing::valid_name("data"),
            size_mib: 32,
            uid: 0,
            gid: 0,
        })?,
        Some(node),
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
            ..NewInstance::new(RequestId::new(), spec)
        })?
        .instance;
    assert!(store.recovery_moves()?.is_empty());

    store.forget_worker(node, RequestId::new(), UnixMillis::from_ms(1))?;
    let found = store.recovery_moves()?;
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, instance.id);
    let record = store.create_relocation(
        "stateful",
        &MoveRequest {
            request_id: RequestId::new(),
            node: None,
        },
        None,
    )?;
    assert_eq!(record.state, State::Stopping);
    assert_eq!(record.checkpoint, None);
    assert_eq!(record.volumes.len(), 1);
    assert!(store.recovery_moves()?.is_empty());
    Ok(())
}

#[test]
fn test_a_move_passes_at_the_project_quota() -> Result {
    let mut store = testing::store()?;
    let team = store.create_project(
        &capsid_model::project::CreateRequest {
            request_id: RequestId::new(),
            name: "team-a".into(),
            quota: capsid_model::project::Quota {
                instances: Some(1),
                snapshot_mib: Some(1),
                ..Default::default()
            },
            policy: None,
        },
        capsid_model::time::UnixMillis::from_ms(1),
    )?;
    store.set_scope(Some(team.id));
    let (from, to) = (NodeId::new(), NodeId::new());
    running_on(&mut store, from, "session")?;
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(to),
    };
    let record = store.create_relocation("session", &request, None)?;
    let checkpoint = captured(&mut store, &record)?;
    let moved = replacement(&mut store, &record, &checkpoint, to)?;
    assert_eq!(store.find_instance("session")?.id, moved.id);
    Ok(())
}
