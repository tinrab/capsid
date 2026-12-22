use capsid_core::testing::Result;
use capsid_model::{
    CheckpointId, DesiredState, Instance, InstanceId, InstanceSpec, NodeId, ObservedState,
    OperationKind, RequestId, Standby,
    checkpoint::{Purpose, State as CheckpointState},
    relocation::State,
    standby::{DEFAULT_EVERY_MS, Save},
    time::UnixMillis,
    worker::CleanupState,
};
use capsid_store::testing::small_spec;

use super::{World, report};

fn saved(name: &str) -> InstanceSpec {
    InstanceSpec {
        standby: Standby::Always,
        ..small_spec(name)
    }
}

impl World {
    fn latest(&self, id: InstanceId) -> Result<Save> {
        Ok(self.find(id)?.saves.latest.ok_or("no save")?)
    }

    // A running sandbox with a volume whose save the other worker has.
    fn with_save(&mut self) -> Result<Instance> {
        let (sandbox, _) = self.with_volume(saved("box"))?;
        self.settle()?;
        assert_eq!(self.latest(sandbox.id)?.node, self.away);
        self.find(sandbox.id)
    }

    // The checkpoints that some worker still has.
    fn checkpoints(&self) -> Result<Vec<(CheckpointId, Purpose)>> {
        let kept = self.core.store.list_checkpoints()?;
        Ok(kept
            .into_iter()
            .filter(|record| record.state != CheckpointState::Deleted)
            .map(|record| (record.id, record.purpose))
            .collect())
    }

    fn restored(&self, node: NodeId, id: InstanceId) -> Option<CheckpointId> {
        let restore = self.workers.told[&(node, id)].restore.as_ref();
        restore.map(|restore| restore.checkpoint)
    }

    // `node` says that the sandbox ended, and that nobody knows how.
    pub(crate) fn crash(&mut self, node: NodeId, id: InstanceId) -> Result {
        let command = self.workers.told[&(node, id)].clone();
        let observed = ObservedState::Unknown {
            reason: "the host restarted".into(),
        };
        let store = &mut self.core.store;
        self.workers.report(
            store,
            node,
            &command,
            observed,
            CleanupState::TerminationConfirmed,
        )
    }
}

#[test]
fn test_a_running_sandbox_has_one_save_and_a_newer_one_replaces_it() -> Result {
    let mut world = World::create()?;
    let plain = world.run(small_spec("plain"))?;
    let sandbox = world.with_save()?;
    let first = world.latest(sandbox.id)?.checkpoint;
    assert!(world.find(sandbox.id)?.serves_traffic());
    assert_eq!(world.find(plain.id)?.saves, Default::default());
    assert_eq!(world.checkpoints()?, [(first, Purpose::Save)]);

    // Not before the interval is over.
    world.settle()?;
    assert_eq!(world.latest(sandbox.id)?.checkpoint, first);
    world.passed_ms = DEFAULT_EVERY_MS;
    world.settle()?;
    let second = world.latest(sandbox.id)?.checkpoint;
    assert_ne!(second, first);
    assert_eq!(world.checkpoints()?, [(second, Purpose::Save)]);
    assert_eq!(world.find(sandbox.id)?.attempt, sandbox.attempt);
    Ok(())
}

#[test]
fn test_a_sandbox_goes_on_from_its_save_when_its_worker_is_gone() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    let save = world.latest(sandbox.id)?;
    world.lose_contact(world.home)?;
    world.settle()?;
    let taken = world.find(sandbox.id)?;
    assert_eq!(taken.worker, world.away);
    assert!(taken.serves_traffic());
    assert_eq!(
        world.restored(world.away, sandbox.id),
        Some(save.checkpoint)
    );

    // The restore fills the volumes, which have their names again.
    let volume = world.core.store.find_volume("data")?;
    assert_eq!(taken.spec.mounts[0].volume, volume.id);
    assert_eq!(volume.worker, world.away);
    assert_ne!(volume.id, sandbox.spec.mounts[0].volume);
    assert_eq!(world.states()?, [State::Moved]);

    // The worker removes what it has once it is back, whatever it reports.
    world.online(report(world.home))?;
    world.passed_ms = DEFAULT_EVERY_MS;
    world.settle()?;
    assert_eq!(world.find(sandbox.id)?.attempt, taken.attempt);
    assert_eq!(world.core.store.list_departures(world.home)?, []);
    assert_eq!(
        world.workers.told[&(world.home, sandbox.id)]
            .instance
            .desired,
        DesiredState::Absent
    );
    let save = world.latest(sandbox.id)?;
    assert_eq!(save.node, world.home);
    assert_eq!(world.checkpoints()?, [(save.checkpoint, Purpose::Save)]);
    Ok(())
}

#[test]
fn test_a_sandbox_without_a_save_waits_for_its_worker() -> Result {
    let mut world = World::create()?;
    let sandbox = world.run(small_spec("plain"))?;
    let unsaved = world.run(saved("new"))?;
    world.lose_contact(world.home)?;
    world.settle()?;
    for id in [sandbox.id, unsaved.id] {
        assert_eq!(world.find(id)?.worker, world.home);
    }
    assert_eq!(world.states()?, []);
    Ok(())
}

#[test]
fn test_a_sandbox_that_ended_without_its_doing_goes_on_from_its_save_once() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    let save = world.latest(sandbox.id)?;
    world.crash(world.home, sandbox.id)?;
    world.settle()?;
    let resumed = world.find(sandbox.id)?;
    assert_eq!(resumed.worker, world.home);
    assert_ne!(resumed.attempt, sandbox.attempt);
    assert!(resumed.serves_traffic());
    assert_eq!(
        world.restored(world.home, sandbox.id),
        Some(save.checkpoint)
    );
    Ok(())
}

#[test]
fn test_a_stopped_sandbox_has_no_save() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    world.core.store.request_operation(
        sandbox.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    world.settle()?;
    assert_eq!(world.find(sandbox.id)?.saves, Default::default());
    assert_eq!(world.checkpoints()?, []);
    Ok(())
}

#[test]
fn test_a_sleeper_keeps_its_save_until_its_standby_is_whole() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    let save = world.latest(sandbox.id)?;
    world.fall_asleep(sandbox.id)?;
    assert_eq!(world.latest(sandbox.id)?, save);
    world.settle()?;
    let asleep = world.find(sandbox.id)?;
    assert!(asleep.asleep());
    assert_eq!(asleep.saves.latest, None);
    let checkpoint = asleep.sleep.ok_or("awake")?.checkpoint;
    assert_eq!(world.checkpoints()?, [(checkpoint, Purpose::Sleep)]);

    world.wake(sandbox.id)?;
    world.settle()?;
    assert!(world.latest(sandbox.id)?.taken_at > save.taken_at);
    Ok(())
}

#[test]
fn test_the_next_save_goes_elsewhere_when_its_worker_is_lost() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    let third = NodeId::new();
    world.online(report(third))?;
    world
        .core
        .store
        .forget_worker(world.away, RequestId::new(), UnixMillis::now())?;
    world.unreachable.insert(world.away);
    world.settle()?;
    assert_eq!(world.latest(sandbox.id)?.node, third);
    Ok(())
}

#[test]
fn test_a_forgotten_worker_s_sandboxes_go_on_from_their_saves() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    world.lose_contact(world.home)?;
    world
        .core
        .store
        .forget_worker(world.home, RequestId::new(), UnixMillis::now())?;
    world.settle()?;
    let taken = world.find(sandbox.id)?;
    assert_eq!(taken.worker, world.away);
    assert!(taken.serves_traffic());
    Ok(())
}

#[test]
fn test_a_call_brings_back_a_sleeper_that_has_only_a_save() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    world.fall_asleep(sandbox.id)?;
    world.lose_contact(world.home)?;
    world.settle()?;
    assert!(world.find(sandbox.id)?.asleep());

    let called = world.wake(sandbox.id)?;
    assert_eq!(called.sleep_error, None);
    world.settle()?;
    let woken = world.find(sandbox.id)?;
    assert_eq!(woken.worker, world.away);
    assert!(woken.serves_traffic() && woken.sleep.is_none());
    Ok(())
}

#[test]
fn test_a_sandbox_goes_back_if_its_new_worker_goes_away_too() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    world.lose_contact(world.home)?;
    world.sweep()?;
    assert_eq!(world.find(sandbox.id)?.worker, world.away);

    world.lose_contact(world.away)?;
    world.online(report(world.home))?;
    world.settle()?;
    let returned = world.find(sandbox.id)?;
    assert_eq!(returned.worker, world.home);
    assert!(returned.serves_traffic());
    assert_eq!(
        returned.spec.mounts[0].volume,
        sandbox.spec.mounts[0].volume
    );
    assert!(matches!(&world.states()?[..], [State::Failed { .. }]));
    Ok(())
}

#[test]
fn test_a_save_that_fails_leaves_the_last_one_and_says_why() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_save()?;
    let save = world.latest(sandbox.id)?;
    world.unreachable.insert(world.away);
    world.passed_ms = DEFAULT_EVERY_MS;
    world.sweep()?;
    let next = world.find(sandbox.id)?.saves.next.ok_or("no next save")?;
    let mut record = world.core.store.find_checkpoint(next.checkpoint)?;
    record.state = CheckpointState::Failed {
        error: "the disk is full".into(),
        source_running: true,
        busy: false,
    };
    world
        .core
        .store
        .observe_checkpoint(&record, UnixMillis::from_ms(1))?;
    world.sweep()?;
    let saves = world.find(sandbox.id)?.saves;
    assert_eq!((saves.latest, saves.next), (Some(save), None));
    assert_eq!(saves.error.as_deref(), Some("the disk is full"));
    assert!(world.find(sandbox.id)?.serves_traffic());
    Ok(())
}
