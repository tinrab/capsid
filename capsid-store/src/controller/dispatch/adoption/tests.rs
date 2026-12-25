use capsid_core::testing::Result;
use capsid_model::{
    OperationKind, RequestId, Valid, VolumeId,
    execution::Command,
    relocation::MoveRequest,
    volume::{Filesystem, backup},
};

use super::*;
use crate::testing::{self, new_instance, small_spec, valid_name};

const MARK_RESTORED: &str = "
    UPDATE execution_channels
    SET record = json_set(record, '$.adopt', json('true'), '$.restored', json('true'))";

fn restore(store: &mut ControllerStore) -> Result {
    let tx = store.connection.write()?;
    records::execute(&tx, MARK_RESTORED, [])?;
    Ok(tx.commit()?)
}

fn held(instance: &Instance) -> Held {
    Held::of(instance, BTreeSet::from([instance.attempt]))
}

fn inventory(instances: Vec<Held>) -> Inventory {
    Inventory {
        instances,
        ..Inventory::default()
    }
}

// Two instances that the worker was sent, and accepted the commands of.
fn accepted(store: &mut ControllerStore, node: NodeId) -> Result<[Command; 2]> {
    for name in ["first", "second"] {
        store.create_instance(new_instance(RequestId::new(), small_spec(name)).on(node))?;
    }
    let commands: [Command; 2] = store
        .worker_commands(node, None)?
        .try_into()
        .map_err(|_| "expected two commands")?;
    store.worker_commands(node, Some(&commands[1].receipt()?))?;
    Ok(commands)
}

#[test]
fn test_a_sandbox_that_the_worker_lacks_is_lost_and_can_start_again() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let [first, second] = accepted(&mut store, node)?;
    let received = second.receipt()?;
    restore(&mut store)?;
    store.adopt_worker(
        node,
        Some(&received),
        &inventory(vec![held(&second.instance)]),
        UnixMillis::now(),
    )?;

    let lost = store.find_instance(first.instance.id)?;
    assert!(
        matches!(&lost.observed, ObservedState::Failed { reason, .. } if reason == MISSING_AFTER_RESTORE),
        "{:?}",
        lost.observed
    );
    assert!(store.completion_ready(&lost)?);
    assert!(store.restart_ready(&lost)?);
    assert_eq!(
        store.find_instance(second.instance.id)?.observed,
        second.instance.observed
    );

    // The worker has no attempt before this one.
    store.request_operation(
        lost.id,
        RequestId::new(),
        OperationKind::Start,
        UnixMillis::now(),
    )?;
    let command = store
        .worker_commands(node, Some(&received))?
        .into_iter()
        .find(|command| command.instance.id == lost.id)
        .ok_or("no command for the restart")?;
    assert_ne!(command.instance.attempt, lost.attempt);
    assert_eq!(command.instance.previous_attempt, None);
    assert_eq!(command.attempts.len(), 1);
    Ok(())
}

#[test]
fn test_a_restored_leader_takes_in_what_a_worker_did_to_its_volumes() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let mut volumes = Vec::new();
    for name in ["kept", "removed", "missing"] {
        let volume = store.create_volume(
            RequestId::new(),
            Valid::create(volume::Spec {
                name: valid_name(name),
                size_mib: 32,
                filesystem: Filesystem::Ext4,
                uid: 0,
                gid: 0,
                runtime: Default::default(),
            })?,
            node,
            UnixMillis::now(),
        )?;
        store.observe_volume(volume.id, volume::State::Ready, UnixMillis::now())?;
        volumes.push(store.find_volume(volume.id)?);
    }

    let [first, second] = accepted(&mut store, node)?;
    let request = backup::CreateRequest {
        request_id: RequestId::new(),
        name: None,
    };
    let pending = store.create_backup("removed", &request, UnixMillis::now())?;
    let target = NodeId::new();
    let request = MoveRequest {
        request_id: RequestId::new(),
        node: Some(target),
        force: false,
    };
    let copy = store.move_volume("missing", &request, target, UnixMillis::now())?;
    restore(&mut store)?;
    let mut unclaimed = volumes[0].clone();
    unclaimed.id = VolumeId::new();
    let mut removed = volumes[1].clone();
    removed.state = volume::State::Removed;
    let answer = Inventory {
        volumes: vec![volumes[0].clone(), removed, unclaimed.clone()],
        ..inventory(vec![held(&first.instance), held(&second.instance)])
    };
    store.adopt_worker(node, Some(&second.receipt()?), &answer, UnixMillis::now())?;

    let states: Vec<_> = volumes
        .iter()
        .map(|volume| Ok(store.find_volume(volume.id)?.state))
        .collect::<Result<_>>()?;
    assert_eq!(
        states,
        [
            volume::State::Ready,
            volume::State::Deleting,
            volume::State::Lost
        ]
    );
    assert!(store.find_volume(unclaimed.id).is_err());
    let failed = store.find_backup(pending.id)?;
    assert!(matches!(failed.state, backup::State::Failed { .. }));

    // The move had finished, so its copy takes the place of the lost one.
    store.observe_volume(copy.id, volume::State::Ready, UnixMillis::now())?;
    let [finished] = store
        .advance_volume_moves(UnixMillis::now())?
        .try_into()
        .map_err(|_| "expected one move")?;
    assert_eq!(
        (finished.id, finished.state),
        (volumes[2].id, volume::State::Removed)
    );
    Ok(())
}
