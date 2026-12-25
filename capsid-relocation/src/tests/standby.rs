use capsid_cluster_protocol::sessions::{FRESH_MS, LIVE_MS};
use capsid_cluster_registry::Registry;
use capsid_core::testing::Result;
use capsid_model::{
    ClusterId, DesiredState, Instance, InstanceId, InstanceSpec, NodeId, OperationKind, RequestId,
    SleepCopy, Valid,
    cluster::MarkRequest,
    drain::DrainRequest,
    project::Limit,
    relocation::{MoveRequest, State},
    standby::Standby,
    time::UnixMillis,
    volume,
};
use capsid_store::{
    Scope,
    testing::{limited_project, small_spec},
};

use super::{World, report};
use crate::wake::wake;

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

    fn move_to(&mut self, id: InstanceId, node: NodeId) -> Result {
        let request = MoveRequest {
            request_id: RequestId::new(),
            node: Some(node),
            force: false,
        };
        self.core
            .store
            .move_instance(id, &request, UnixMillis::now())?;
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
fn test_a_standby_goes_under_another_value_of_the_spread_label() -> Result {
    let mut world = World::create()?;
    let mut zoned = |node: NodeId, zone: &str| -> Result {
        world.online(report(node))?;
        let request = MarkRequest {
            labels: [("zone".to_owned(), Some(zone.to_owned()))].into(),
            ..MarkRequest::default()
        };
        Registry::load(&world.core.root, &world.core.store)?.mark(node, &request)?;
        Ok(())
    };
    let (home, beside) = (NodeId::new(), NodeId::new());
    zoned(home, "a")?;
    zoned(beside, "a")?;
    let apart = NodeId::new();
    zoned(apart, "b")?;
    world.forget(world.away)?;
    world.forget(world.home)?;
    world.home = home;

    let mut spec = guarded("box");
    spec.placement.spread = Some("zone".into());
    let sandbox = world.run(spec)?;
    world.fall_asleep(sandbox.id)?;
    world.sweep()?;
    assert_eq!(
        world.standby(sandbox.id)?.map(|standby| standby.node),
        Some(apart)
    );

    // Any other worker is better than none.
    world.drain(apart)?;
    world.sweep()?;
    assert_eq!(
        world.standby(sandbox.id)?.map(|standby| standby.node),
        Some(beside)
    );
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
fn test_a_standby_counts_toward_the_project_s_quota() -> Result {
    let mut world = World::create()?;
    // Its own disk and volume, and not a second volume.
    let limits = vec![(Limit::DiskMib, Some(95))];
    let team = limited_project(&mut world.core.store, "team", limits)?;
    world.core.store.set_scope(Scope::Project(team.id));
    let (sandbox, _) = world.with_volume(guarded("box"))?;
    world.fall_asleep(sandbox.id)?;
    world.settle()?;
    let sleep = world.find(sandbox.id)?.sleep.ok_or("awake")?;
    assert_eq!(sleep.standby, None);
    let error = sleep.standby_error.ok_or("no reason")?;
    assert!(error.contains("disk"), "{error}");
    assert_eq!(world.wake(sandbox.id)?.desired, DesiredState::Running);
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
fn test_a_move_goes_on_from_a_standby_where_it_goes_and_drops_one_elsewhere() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_standby()?;
    let copy = world.whole_standby(sandbox.id)?.volumes[0].to;
    world.move_to(sandbox.id, world.away)?;
    world.settle()?;
    let moved = world.find(sandbox.id)?;
    assert_eq!((moved.worker, moved.asleep()), (world.away, true));
    assert_eq!(Some(moved.spec.mounts[0].volume), copy);

    // Its new standby is where it came from.
    assert_eq!(world.whole_standby(sandbox.id)?.node, world.home);
    let third = NodeId::new();
    world.online(report(third))?;
    world.move_to(sandbox.id, third)?;
    world.settle()?;
    assert_eq!(world.find(sandbox.id)?.worker, third);
    assert_eq!(world.states()?, [State::Moved, State::Moved]);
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
fn test_a_wake_asked_of_its_own_worker_gives_the_standby_up() -> Result {
    let mut world = World::create()?;
    let sandbox = world.with_standby()?;
    assert_eq!(world.wake(sandbox.id)?.desired, DesiredState::Running);
    world.lose_contact(world.home)?;
    wake(&mut world.core.context()?, sandbox.id)?;
    world.settle()?;
    let waiting = world.find(sandbox.id)?;
    assert_eq!(waiting.worker, world.home);
    assert!(!waiting.serves_traffic());
    assert_eq!(world.states()?, []);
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
