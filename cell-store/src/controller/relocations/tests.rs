use cell_model::{
    DesiredState, InstanceSpec, NodeId, OperationKind,
    checkpoint::{self, Checkpoint},
    drain::DrainRequest,
    restart::Policy,
};

use super::*;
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
    let mut checkpoint =
        store.find_checkpoint(cell_model::CheckpointId::from_uuid(record.checkpoint))?;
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
        cell_model::time::UnixMillis::now(),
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
    let inspection = store.node_drain(node, cell_model::time::UnixMillis::now())?;
    assert!(matches!(
        inspection.blockers[..],
        [cell_model::drain::Blocker::Moving { instance }] if instance == source.id
    ));
    let mut failed = record.clone();
    failed.state = State::Failed {
        reason: "no worker".into(),
    };
    assert!(store.advance_relocation(&record, &failed)?);
    assert!(store.drain_moves()?.is_empty());
    Ok(())
}
