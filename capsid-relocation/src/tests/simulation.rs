use std::{array, thread, time::Instant};

use capsid_cluster_protocol::sessions::LIVE_MS;
use capsid_core::{testing::Result, units::DAY_MS};
use capsid_model::{
    DesiredState, Instance, InstanceId, InstanceSpec, NodeId, ObservedState, OperationKind,
    RequestId, SleepReason,
    failure::GRACE_MS,
    relocation::{MoveRequest, State},
    standby::{LEASE_MS, Standby},
    time::UnixMillis,
    volume,
    worker::CleanupState,
};
use capsid_store::testing::{new_instance, small_spec};

use super::{World, report};
use crate::poll;

// How late the supervisor of a busy host may notice that a lease ran out.
const MAX_STALL_MS: u64 = 9_000;

const MAX_PASSED_MS: u64 = 12_000;

// The leader's clock since its boot has nothing to do with a worker's.
const MAX_LEADER_AHEAD_MS: u64 = 2 * DAY_MS;

const SEEDS: usize = 48;

const THREADS: usize = 8;

const STEPS: usize = 250;

// How often the sandbox may have to be started again before it runs.
const STARTS: usize = 6;

struct Rng(u64);

impl Rng {
    fn below(&mut self, count: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % count
    }

    fn of(&mut self, nodes: [NodeId; 3]) -> NodeId {
        match self.below(3) {
            0 => nodes[0],
            1 => nodes[1],
            _ => nodes[2],
        }
    }
}

// What the seeds came through, so that a change can't leave the test idle.
#[derive(Debug, Default)]
struct Seen {
    moves: usize,

    failed_landings: usize,

    standbys: usize,

    failovers: usize,

    takeovers: usize,

    paused: usize,
}

impl Seen {
    fn add(&mut self, states: &[State]) {
        for state in states {
            match state {
                State::Moved => self.moves += 1,
                State::Failed { reason } if reason.contains("on its new worker") => {
                    self.failed_landings += 1;
                }
                _ => {}
            }
        }
    }
}

// A worker that was told to run a sandbox runs it until it hears otherwise,
// reachable or not, or until its lease runs out if it has one.
fn runners(world: &World, id: InstanceId) -> Result<Vec<NodeId>> {
    let mut now = world.now()?;
    now.ms -= MAX_STALL_MS;
    Ok(told(world, id)
        .filter(|(node, instance)| {
            instance.spec.standby != Standby::Always
                || world
                    .leases
                    .get(node)
                    .is_some_and(|leases| !leases.left(instance.attempt, &now).is_zero())
        })
        .map(|(node, _)| node)
        .collect())
}

fn told(world: &World, id: InstanceId) -> impl Iterator<Item = (NodeId, &Instance)> {
    world
        .workers
        .told
        .iter()
        .filter(move |((_, instance), command)| {
            *instance == id && command.instance.desired == DesiredState::Running
        })
        .map(|((node, _), command)| (*node, &command.instance))
}

// What can happen to the workers of a sandbox that has a standby while it runs.
// Only time tells the leader who is gone.
fn disturb(world: &mut World, rng: &mut Rng, id: InstanceId, node: NodeId) -> Result {
    match rng.below(16) {
        0 | 1 => {
            let own = world.find(id)?.worker;
            let node = if rng.below(2) == 0 { own } else { node };
            world.unreachable.insert(node);
        }
        2 | 3 => {
            if world.unreachable.remove(&node) && rng.below(2) == 0 {
                world.late.insert(node);
            }
        }
        4 => {
            world.epoch += 1;
            world.leader_ahead_ms = rng.below(MAX_LEADER_AHEAD_MS);
        }
        5 => {
            let instance = world.find(id)?;
            let node = instance.worker;
            let runs = told(world, id)
                .any(|(at, running)| at == node && running.attempt == instance.attempt);
            if runs && !world.unreachable.contains(&node) {
                world.crash(node, id)?;
            }
        }
        _ => {
            let ms = rng.below(MAX_PASSED_MS);
            world.pass(ms)?;
            world.sweep()?;
        }
    }
    Ok(())
}

// The memory that a sandbox went on from and its volumes are from one save.
fn check_filled(world: &World, instance: &Instance) -> Result {
    let saved = world
        .core
        .store
        .list_relocations()?
        .into_iter()
        .rfind(|record| record.instance == instance.id && record.saved_at.is_some())
        .and_then(|record| record.checkpoint);
    for mount in &instance.spec.mounts {
        let volume = world.core.store.find_volume(mount.volume)?;
        let Some(volume::Source::Checkpoint { id, .. }) = volume.source else {
            return Err("a volume is not from a save".into());
        };
        assert_eq!(Some(id), saved);
    }
    Ok(())
}

// Wakes the sandbox, or starts it if it ended and nothing else brings it back.
fn call(world: &mut World, id: InstanceId) -> Result {
    let instance = world.wake(id)?;
    let goes_on = instance.sleep.is_some() || world.core.store.resumes_saved(&instance)?;
    let next = match &instance.observed {
        _ if goes_on => None,
        ObservedState::Unknown { .. } => Some(OperationKind::Stop),
        ObservedState::Failed { .. } | ObservedState::Stopped { .. } => Some(OperationKind::Start),
        _ => None,
    };
    if let Some(next) = next {
        // Refused while it still cleans up, or moves.
        let store = &mut world.core.store;
        let _ = store.request_operation(id, RequestId::new(), next, UnixMillis::now());
    }
    Ok(())
}

// Does one thing that can happen next, to the sandbox or to a worker. The
// controller and the workers act more often than things go wrong.
fn step(world: &mut World, rng: &mut Rng, id: InstanceId, nodes: [NodeId; 3]) -> Result {
    let node = rng.of(nodes);
    let always = world.find(id)?.spec.standby == Standby::Always;
    if always && rng.below(4) == 0 {
        return disturb(world, rng, id, node);
    }

    match rng.below(40) {
        // One that sleeps or ends has no use for its saves, so it seldom does, and
        // callers bring it back.
        0..=4 | 23..=25 if always && rng.below(8) != 0 => call(world, id)?,
        // The controller refuses these two while the sandbox wakes or moves.
        0..=3 => {
            let _ = world.core.store.sleep_instance(
                id,
                RequestId::new(),
                SleepReason::Requested,
                UnixMillis::from_ms(0),
            );
        }
        4 => {
            let request = MoveRequest {
                request_id: RequestId::new(),
                node: Some(node),
                force: false,
            };
            let _ = world
                .core
                .store
                .move_instance(id, &request, UnixMillis::from_ms(0));
        }
        5 | 6 => call(world, id)?,
        7..=9 if always => {
            world.pass(rng.below(MAX_PASSED_MS))?;
        }
        7 => world.lose_contact(node)?,
        8 | 9 => world.online(report(node))?,
        10 | 11 => world.sweep()?,
        12..=20 => poll(&mut world.core.context()?)?,
        21 | 22 => world
            .core
            .store
            .advance_sleep(UnixMillis::now(), Instant::now())?,
        23..=25 => {
            let node = world.find(id)?.worker;
            if !world.unreachable.contains(&node) {
                let store = &mut world.core.store;
                match rng.below(3) {
                    0 => world.workers.run_unheard(store, node)?,
                    1 => world
                        .workers
                        .run_failing(store, node, CleanupState::Pending)?,
                    _ => world.workers.run_failing(
                        store,
                        node,
                        CleanupState::TerminationConfirmed,
                    )?,
                }
            }
        }
        26..=32 => {
            let node = world.find(id)?.worker;
            world.work(node)?;
        }
        _ => world.work(node)?,
    }
    Ok(())
}

fn play(seed: u64, standby: Standby, seen: &mut Seen) -> Result {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut world = World::create()?;
    let third = NodeId::new();
    world.online(report(third))?;
    let nodes = [world.home, world.away, third];
    let spec = InstanceSpec {
        standby,
        ..small_spec("box")
    };
    let id = if seed.is_multiple_of(2) {
        world.run(spec)?.id
    } else {
        world.with_volume(spec)?.0.id
    };

    // Its leases come and go with those of another, on workers they share.
    let neighbour = match standby {
        Standby::Always => Some(world.run(InstanceSpec {
            standby,
            ..small_spec("neighbour")
        })?),
        Standby::None | Standby::Asleep => None,
    };
    let mut guarded = None;
    for count in 0..STEPS {
        let before = world.find(id)?;
        step(&mut world, &mut rng, id, nodes)?;
        let running = runners(&world, id)?;
        assert!(running.len() <= 1, "seed {seed}, step {count}: {running:?}");
        if let Some(neighbour) = &neighbour {
            let running = runners(&world, neighbour.id)?;
            assert!(running.len() <= 1, "seed {seed}, step {count}: {running:?}");
        }

        let after = world.find(id)?;
        if after.worker != before.worker
            && guarded == Some(after.worker)
            && world.unreachable.contains(&before.worker)
        {
            seen.failovers += 1;
        }

        if after.worker != before.worker && after.saves.restored != before.saves.restored {
            seen.takeovers += 1;
            check_filled(&world, &after)?;
        }
        seen.paused += usize::from(told(&world, id).count() > running.len());

        let whole = after
            .sleep
            .as_ref()
            .and_then(|sleep| sleep.whole_standby())
            .map(|standby| standby.node);
        seen.standbys += usize::from(whole.is_some() && whole != guarded);
        guarded = whole.or(guarded);
    }

    // Left alone, it comes back, and is in one place only.
    world.unreachable.clear();
    world.late.clear();
    for node in nodes {
        world.online(report(node))?;
    }
    world.pass(1)?;
    for _ in 0..STARTS {
        world.settle()?;
        let instance = world.find(id)?;
        if instance.serves_traffic() {
            break;
        }

        call(&mut world, id)?;
    }

    // The worker it left last may still have things to remove.
    world.settle()?;
    let instance = world.find(id)?;
    assert!(instance.serves_traffic(), "seed {seed}: {instance:?}");
    world.pass(1)?;
    assert_eq!(runners(&world, id)?, [instance.worker], "seed {seed}");
    for node in nodes {
        assert_eq!(world.core.store.list_departures(node)?, [], "seed {seed}");
    }
    seen.add(&world.states()?);
    Ok(())
}

// The seeds of one thread.
fn play_every(first: usize, seeds: usize, standby: Standby) -> Result<Seen, String> {
    let mut seen = Seen::default();
    for seed in (first..seeds).step_by(THREADS) {
        play(seed as u64, standby, &mut seen).map_err(|error| format!("seed {seed}: {error}"))?;
    }
    Ok(seen)
}

fn play_all(seeds: usize, standby: Standby) -> Result<Seen> {
    let played = thread::scope(|scope| {
        let threads: [_; THREADS] =
            array::from_fn(|first| scope.spawn(move || play_every(first, seeds, standby)));
        threads
            .into_iter()
            .map(|thread| thread.join().map_err(|_| "a seed broke the rule")?)
            .collect::<Result<Vec<_>, _>>()
    })?;
    let mut seen = Seen::default();
    for part in played {
        seen.moves += part.moves;
        seen.failed_landings += part.failed_landings;
        seen.standbys += part.standbys;
        seen.failovers += part.failovers;
        seen.takeovers += part.takeovers;
        seen.paused += part.paused;
    }
    Ok(seen)
}

#[test]
fn test_at_most_one_worker_runs_a_sandbox_whatever_happens_to_it() -> Result {
    let seen = play_all(SEEDS, Standby::Asleep)?;

    let idle = [
        seen.moves,
        seen.failed_landings,
        seen.standbys,
        seen.failovers,
    ]
    .contains(&0);
    assert!(!idle, "{seen:?}");
    Ok(())
}

// The two moments that random steps seldom reach: a report that comes as the
// leader gives a worker up, and one after the sandbox went elsewhere.
#[test]
fn test_a_worker_that_comes_back_gets_no_lease_for_what_may_run_elsewhere() -> Result {
    let mut world = World::create()?;
    let spec = |name| InstanceSpec {
        standby: Standby::Always,
        ..small_spec(name)
    };
    let sandbox = world.run(spec("box"))?.id;
    world.settle()?;
    assert_eq!(runners(&world, sandbox)?, [world.home]);

    world.unreachable.insert(world.home);
    world.pass(LIVE_MS)?;
    assert_eq!(runners(&world, sandbox)?, [world.home]);
    world.pass(LEASE_MS)?;
    assert_eq!(runners(&world, sandbox)?, []);
    world.unreachable.remove(&world.home);
    world.late.insert(world.home);
    world.pass(GRACE_MS)?;
    assert_eq!(runners(&world, sandbox)?, []);
    world.sweep()?;
    world.work(world.away)?;
    world.heartbeat()?;
    assert_eq!(runners(&world, sandbox)?, [world.away]);

    // What runs there now has a lease, and the old attempt doesn't share it.
    world.pass(1)?;
    let new = new_instance(RequestId::new(), spec("new")).on(world.home);
    world.core.store.create_instance(new)?;
    world.pass(1)?;
    assert_eq!(runners(&world, sandbox)?, [world.away]);
    Ok(())
}

#[test]
fn test_a_sandbox_never_runs_where_its_lease_ended_and_where_its_save_went() -> Result {
    let seen = play_all(SEEDS / 2, Standby::Always)?;
    let idle = [seen.moves, seen.takeovers, seen.paused].contains(&0);
    assert!(!idle, "{seen:?}");
    Ok(())
}
