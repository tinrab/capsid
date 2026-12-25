use std::num::NonZeroU64;

use capsid_core::testing::Result;
use capsid_model::{
    InstanceSpec, OperationKind, RequestId, Valid, VolumeId,
    execution::Command,
    relocation::MoveRequest,
    restart::{Control, Decision, Phase, Plan, Policy, decision},
    volume::{Filesystem, backup},
    worker::CleanupState,
};

use super::*;
use crate::{
    controller::dispatch::tests::observation,
    testing::{self, candidate, new_instance, small_spec, valid_name, workers::Workers},
};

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

// What the worker accepted from a controller whose history the restore lost.
fn later(command: &Command, sequence: u64) -> Result<Receipt> {
    let mut later = command.clone();
    later.sequence = NonZeroU64::new(sequence).ok_or("zero")?;
    Ok(later.receipt()?)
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
fn test_a_restored_channel_goes_on_after_the_workers_receipt_and_names_strays() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let [first, second] = accepted(&mut store, node)?;
    assert_eq!(
        store.worker_unadopted(node, Some(&second.receipt()?))?,
        None
    );

    let received = later(&second, 7)?;
    assert!(store.worker_commands(node, Some(&received)).is_err());
    restore(&mut store)?;
    // The leader asks until it has the answer.
    for _ in 0..2 {
        assert_eq!(
            store.worker_unadopted(node, Some(&received))?,
            Some(Vec::new())
        );
        store.worker_receipt(node, Some(&received))?;
    }

    let mut stray = held(&second.instance);
    stray.instance = InstanceId::new();
    let unknown = stray.instance;
    let answer = inventory(vec![held(&first.instance), held(&second.instance), stray]);
    store.adopt_worker(node, Some(&received), &answer, UnixMillis::now())?;
    assert_eq!(store.worker_unadopted(node, Some(&received))?, None);
    assert_eq!(store.worker_strays(node)?, [unknown]);

    let next = store.worker_commands(node, Some(&received))?;
    let sent: Vec<_> = next
        .iter()
        .map(|command| (command.sequence.get(), command.instance.id))
        .collect();
    assert_eq!(sent, [(8, first.instance.id), (9, second.instance.id)]);

    // The worker reports that it stopped the stray.
    let mut stopped = second;
    stopped.instance.id = unknown;
    let observed = ObservedState::Stopped { outcome: None };
    let report = observation(&stopped, 1, observed, CleanupState::Pending)?;
    store.worker_observation(node, &report, UnixMillis::now())?;
    assert_eq!(store.worker_strays(node)?, []);
    Ok(())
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
fn test_a_replica_that_the_worker_lacks_starts_again_by_its_policy() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let spec = InstanceSpec {
        restart: Policy::UnlessStopped,
        ..small_spec("replica")
    };
    let replica = store
        .create_instance(new_instance(RequestId::new(), spec).on(node))?
        .instance;
    let mut workers = Workers::default();
    workers.run(&mut store, node)?;
    restore(&mut store)?;
    store.adopt_worker(node, None, &Inventory::default(), UnixMillis::now())?;

    let lost = store.find_instance(replica.id)?;
    assert_eq!(decision(lost.spec.restart, &lost.observed), Decision::Retry);
    let plan = Plan {
        attempt: lost.attempt,
        previous: lost.observed.clone(),
        stop_request: RequestId::new(),
        start_request: RequestId::new(),
        not_before: UnixMillis::from_ms(0),
    };
    let waiting = Control {
        phase: Phase::Backoff {
            plan: Box::new(plan.clone()),
            waiting: None,
        },
        ..lost.restart.clone()
    };
    store.observe_restart(
        lost.id,
        lost.attempt,
        &lost.restart,
        waiting,
        UnixMillis::now(),
    )?;
    assert!(store.start_restart(lost.id, &plan, UnixMillis::now(), &[candidate(node)])?);
    let commands = store.worker_commands(node, None)?;
    assert_eq!(commands.len(), 1);
    assert_ne!(commands[0].instance.attempt, lost.attempt);
    assert_eq!(commands[0].instance.previous_attempt, None);
    Ok(())
}

#[test]
fn test_an_empty_journal_gets_what_it_was_never_sent_and_loses_the_rest() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let [first, _] = accepted(&mut store, node)?;
    let unsent = store
        .create_instance(new_instance(RequestId::new(), small_spec("third")).on(node))?
        .instance;
    restore(&mut store)?;
    assert_eq!(
        store.worker_unadopted(node, None)?,
        Some(vec![unsent.id]),
        "a worker is asked only about what it may have removed since"
    );
    store.adopt_worker(node, None, &Inventory::default(), UnixMillis::now())?;

    assert!(store.find_instance(first.instance.id)?.observed.ended());
    let commands = store.worker_commands(node, None)?;
    assert_eq!(commands[0].sequence.get(), 1);
    assert!(
        commands
            .iter()
            .any(|command| command.instance.id == unsent.id)
    );
    Ok(())
}

#[test]
fn test_an_instance_that_was_made_and_removed_since_is_lost() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let [first, second] = accepted(&mut store, node)?;
    let unsent = store
        .create_instance(new_instance(RequestId::new(), small_spec("third")).on(node))?
        .instance;
    restore(&mut store)?;
    let answer = Inventory {
        removed: vec![unsent.id],
        ..inventory(vec![held(&first.instance), held(&second.instance)])
    };
    store.adopt_worker(node, Some(&later(&second, 9)?), &answer, UnixMillis::now())?;
    assert!(store.find_instance(unsent.id)?.observed.ended());
    Ok(())
}

#[test]
fn test_an_instance_that_restarted_since_goes_on_with_its_newest_attempt() -> Result {
    let mut store = testing::store()?;
    let node = NodeId::new();
    let [first, second] = accepted(&mut store, node)?;
    restore(&mut store)?;
    let received = later(&second, 5)?;
    let mut newer = held(&first.instance);
    newer.previous_attempt = Some(newer.attempt);
    newer.attempt = AttemptId::new();
    newer.attempts.insert(newer.attempt);
    let answer = inventory(vec![newer.clone(), held(&second.instance)]);
    store.adopt_worker(node, Some(&received), &answer, UnixMillis::now())?;

    let instance = store.find_instance(first.instance.id)?;
    assert_eq!(instance.attempt, newer.attempt);
    assert_eq!(instance.previous_attempt, newer.previous_attempt);
    assert_eq!(instance.desired, DesiredState::Running);
    let command = store
        .worker_commands(node, Some(&received))?
        .into_iter()
        .find(|command| command.instance.id == instance.id)
        .ok_or("no command")?;
    let named: BTreeSet<AttemptId> = command.attempts.iter().map(|attempt| attempt.id).collect();
    assert_eq!(named, newer.attempts);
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
