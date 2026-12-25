use capsid_cluster_protocol::sessions::{FRESH_MS, LIVE_MS};
use capsid_core::testing::Result;
use capsid_model::{
    ClusterId, DesiredState, Instance, InstanceId, InstanceSpec, NodeId, OperationKind, RequestId,
    SleepCopy, Valid, drain::DrainRequest, standby::Standby, time::UnixMillis, volume,
};
use capsid_store::testing::small_spec;

use super::{World, report};

fn guarded(name: &str) -> InstanceSpec {
    InstanceSpec {
        standby: Standby::Asleep,
        ..small_spec(name)
    }
}

impl World {
    fn standby(&self, id: InstanceId) -> Result<Option<SleepCopy>> {
        Ok(self.find(id)?.sleep.and_then(|sleep| sleep.standby))
    }

    fn whole_standby(&self, id: InstanceId) -> Result<SleepCopy> {
        let sleep = self.find(id)?.sleep.ok_or("the sandbox is awake")?;
        Ok(sleep.whole_standby().ok_or("no whole standby")?.clone())
    }

    // A sandbox with a volume that sleeps at home with a whole standby away.
    fn with_standby(&mut self) -> Result<Instance> {
        let (sandbox, _) = self.with_volume(guarded("box"))?;
        self.fall_asleep(sandbox.id)?;
        self.settle()?;
        assert_eq!(self.whole_standby(sandbox.id)?.node, self.away);
        self.find(sandbox.id)
    }

    fn forget(&mut self, node: NodeId) -> Result {
        self.unreachable.insert(node);
        self.core
            .store
            .forget_worker(node, RequestId::new(), UnixMillis::now())?;
        Ok(())
    }

    fn drain(&mut self, node: NodeId) -> Result {
        let request = DrainRequest {
            request_id: RequestId::new(),
            timeout_ms: 60_000,
        };
        self.core
            .store
            .drain_node(node, Valid::create(request)?, UnixMillis::now())?;
        Ok(())
    }

    // Which of the two workers have a volume.
    fn kept(&self) -> Result<Vec<NodeId>> {
        let mut kept = Vec::new();
        for node in [self.home, self.away] {
            let volumes = self.core.store.volume_snapshot(ClusterId::new(), node)?;
            if volumes
                .volumes
                .iter()
                .any(|volume| volume.state == volume::State::Ready)
            {
                kept.push(node);
            }
        }
        Ok(kept)
    }
}

#[test]
fn test_a_sleeper_that_asks_for_a_standby_has_one_until_it_wakes() -> Result {
    let mut world = World::create()?;
    let plain = world.run(small_spec("plain"))?;
    world.fall_asleep(plain.id)?;
    let sandbox = world.with_standby()?;
    assert_eq!(world.standby(plain.id)?, None);
    assert_eq!(world.kept()?, [world.home, world.away]);

    let checkpoint = sandbox.sleep.ok_or("awake")?.checkpoint;
    let woken = world.wake(sandbox.id)?;
    assert_eq!(
        (woken.worker, woken.desired),
        (world.home, DesiredState::Running)
    );
    assert_eq!(world.standby(sandbox.id)?, None);
    assert_eq!(world.core.store.find_checkpoint(checkpoint)?.copy, None);
    world.settle()?;
    assert!(world.find(sandbox.id)?.serves_traffic());
    assert_eq!(world.kept()?, [world.home]);

    world.fall_asleep(sandbox.id)?;
    world.settle()?;
    assert_eq!(world.whole_standby(sandbox.id)?.node, world.away);
    Ok(())
}

#[test]
fn test_a_standby_that_lost_its_worker_is_made_again_elsewhere() -> Result {
    for drained in [true, false] {
        let mut world = World::create()?;
        let sandbox = world.with_standby()?;
        let before = world.away;
        if drained {
            world.drain(before)?;
        } else {
            world.forget(before)?;
        }

        world.sweep()?;
        world.work(before)?;
        assert_eq!(world.standby(sandbox.id)?, None);
        assert!(
            world
                .find(sandbox.id)?
                .sleep
                .ok_or("awake")?
                .standby_error
                .is_some()
        );
        assert_eq!(world.kept()?, [world.home]);

        world.away = NodeId::new();
        world.online(report(world.away))?;
        world.settle()?;
        assert_eq!(world.whole_standby(sandbox.id)?.node, world.away);
    }
    Ok(())
}

#[test]
fn test_another_user_of_its_volume_ends_a_standby() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_standby()?;
    let mut other = small_spec("other");
    other.mounts.clone_from(&sandbox.spec.mounts);
    let other = world.run(other)?;
    world.sweep()?;
    assert_eq!(world.standby(sandbox.id)?, None);

    let store = &mut world.core.store;
    store.request_operation(
        other.id,
        RequestId::new(),
        OperationKind::Stop,
        UnixMillis::now(),
    )?;
    world.workers.run(store, world.home)?;
    store.request_operation(
        other.id,
        RequestId::new(),
        OperationKind::Remove,
        UnixMillis::now(),
    )?;
    world.settle()?;
    assert_eq!(world.whole_standby(sandbox.id)?.node, world.away);
    Ok(())
}

#[test]
fn test_a_sandbox_wakes_at_its_standby_when_its_worker_is_unavailable() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_standby()?;
    world.lose_contact(world.home)?;
    assert_eq!(world.wake(sandbox.id)?.sleep_error, None);
    world.settle()?;
    let woken = world.find(sandbox.id)?;
    assert_eq!(woken.worker, world.away);
    assert!(woken.serves_traffic());
    assert!(
        world.workers.told[&(world.away, sandbox.id)]
            .restore
            .is_some()
    );

    // The old worker removes what it has once it is back.
    world.online(report(world.home))?;
    world.settle()?;
    let told = &world.workers.told[&(world.home, sandbox.id)];
    assert_eq!(told.instance.desired, DesiredState::Absent);
    assert_eq!(world.core.store.list_departures(world.home)?, []);
    assert_eq!(world.kept()?, [world.away]);
    assert!(world.find(sandbox.id)?.serves_traffic());
    Ok(())
}

#[test]
fn test_a_standby_waits_until_its_sandbox_s_worker_counts_as_unavailable() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_standby()?;
    // One that missed a heartbeat may have died, though it counts as online.
    for silent_ms in [FRESH_MS, LIVE_MS] {
        world.silence(world.home, silent_ms)?;
        let waiting = world.wake(sandbox.id)?;
        let error = waiting.sleep_error.clone().ok_or("no reason")?;
        assert!(waiting.asleep() && error.contains("takes over"), "{error}");
    }

    world.online(report(world.home))?;
    let woken = world.wake(sandbox.id)?;
    assert_eq!(
        (woken.worker, woken.desired),
        (world.home, DesiredState::Running)
    );
    assert_eq!(world.states()?, []);
    Ok(())
}

#[test]
fn test_a_half_made_standby_takes_nothing_over() -> Result {
    let mut world = World::create()?;
    let (sandbox, _) = world.with_volume(guarded("box"))?;
    world.fall_asleep(sandbox.id)?;
    world.sweep()?;
    assert!(world.standby(sandbox.id)?.is_some());
    world.lose_contact(world.home)?;
    let waiting = world.wake(sandbox.id)?;
    let error = waiting.sleep_error.ok_or("no reason")?;
    assert!(error.contains("only on that worker"), "{error}");
    assert_eq!(world.states()?, []);

    world.forget(world.home)?;
    let failed = world.find(sandbox.id)?;
    assert!(failed.sleep.is_none() && !failed.asleep());
    world.settle()?;
    assert_eq!(world.kept()?, Vec::<NodeId>::new());
    Ok(())
}

#[test]
fn test_a_forgotten_worker_s_sleepers_go_on_sleeping_at_their_standbys() -> Result {
    let mut world = World::create()?;
    let plain = world.run(small_spec("plain"))?;
    world.fall_asleep(plain.id)?;
    let sandbox = world.with_standby()?;
    world.lose_contact(world.home)?;
    world.forget(world.home)?;
    let third = NodeId::new();
    world.online(report(third))?;
    world.home = third;
    world.settle()?;
    let moved = world.find(sandbox.id)?;
    assert_eq!((moved.worker, moved.asleep()), (world.away, true));
    assert_eq!(world.whole_standby(sandbox.id)?.node, third);
    assert!(world.find(plain.id)?.sleep.is_none());
    assert_eq!(world.kept()?, [third, world.away]);

    assert_eq!(world.wake(sandbox.id)?.desired, DesiredState::Running);
    world.settle()?;
    assert!(world.find(sandbox.id)?.serves_traffic());
    Ok(())
}
