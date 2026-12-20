use std::{array, thread, time::Instant};

use capsid_core::testing::Result;
use capsid_model::{
    DesiredState, InstanceId, InstanceSpec, NodeId, ObservedState, OperationKind, RequestId,
    SleepReason,
    relocation::{MoveRequest, State},
    time::UnixMillis,
    worker::CleanupState,
};
use capsid_store::testing::small_spec;

use super::{World, report};
use crate::poll;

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
// reachable or not.
fn runners(world: &World, id: InstanceId) -> Vec<NodeId> {
    world
        .workers
        .told
        .iter()
        .filter(|((_, instance), command)| {
            *instance == id && command.instance.desired == DesiredState::Running
        })
        .map(|((node, _), _)| *node)
        .collect()
}

// Wakes the sandbox, or starts it if it failed on its own.
fn call(world: &mut World, id: InstanceId) -> Result {
    let instance = world.wake(id)?;
    if matches!(instance.observed, ObservedState::Failed { .. }) && instance.sleep.is_none() {
        // Refused while it still cleans up, or moves.
        let store = &mut world.core.store;
        let _ = store.request_operation(id, RequestId::new(), OperationKind::Start);
    }
    Ok(())
}

// Does one thing that can happen next, to the sandbox or to a worker. The
// controller and the workers act more often than things go wrong.
fn step(world: &mut World, rng: &mut Rng, id: InstanceId, nodes: [NodeId; 3]) -> Result {
    let node = rng.of(nodes);
    match rng.below(40) {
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
            let _ = world.core.store.create_relocation(id, &request, None);
        }
        5 | 6 => call(world, id)?,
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

fn play(seed: u64, seen: &mut Seen) -> Result {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut world = World::create()?;
    let third = NodeId::new();
    world.online(report(third))?;
    let nodes = [world.home, world.away, third];
    let spec = InstanceSpec {
        sleep_standby: true,
        ..small_spec("box")
    };
    let id = if seed.is_multiple_of(2) {
        world.run(spec)?.id
    } else {
        world.with_volume(spec)?.0.id
    };

    let mut standby = None;
    for count in 0..STEPS {
        let before = world.find(id)?;
        step(&mut world, &mut rng, id, nodes)?;
        let running = runners(&world, id);
        assert!(running.len() <= 1, "seed {seed}, step {count}: {running:?}");

        let after = world.find(id)?;
        if after.worker != before.worker
            && standby == Some(after.worker)
            && world.unreachable.contains(&before.worker)
        {
            seen.failovers += 1;
        }

        let whole = after
            .sleep
            .as_ref()
            .and_then(|sleep| sleep.whole_standby())
            .map(|standby| standby.node);
        seen.standbys += usize::from(whole.is_some() && whole != standby);
        standby = whole.or(standby);
    }

    // Left alone, it comes back, and is in one place only.
    for node in nodes {
        world.online(report(node))?;
    }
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
    assert_eq!(runners(&world, id), [instance.worker], "seed {seed}");
    for node in nodes {
        assert_eq!(world.core.store.departures(node)?, [], "seed {seed}");
    }
    seen.add(&world.states()?);
    Ok(())
}

// The seeds of one thread.
fn play_every(first: usize) -> Result<Seen, String> {
    let mut seen = Seen::default();
    for seed in (first..SEEDS).step_by(THREADS) {
        play(seed as u64, &mut seen).map_err(|error| format!("seed {seed}: {error}"))?;
    }
    Ok(seen)
}

#[test]
fn test_at_most_one_worker_runs_a_sandbox_whatever_happens_to_it() -> Result {
    let played = thread::scope(|scope| {
        let threads: [_; THREADS] = array::from_fn(|first| scope.spawn(move || play_every(first)));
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
    }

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
