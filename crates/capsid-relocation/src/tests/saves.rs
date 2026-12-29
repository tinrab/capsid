use capsid_core::testing::Result;
use capsid_model::{
    CheckpointId, DesiredState, Instance, InstanceId, InstanceSpec, NodeId, ObservedState,
    checkpoint::{Purpose, State as CheckpointState},
    relocation::State,
    standby::{DEFAULT_EVERY_MS, Save, Standby},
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
