// Replicas that load, claim, and release the shards of one ledger by the lists
// they get, while some of them hang, die, or are replaced.

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::{random::Rng, testing::Result, uuid::Uuid};
use capsid_model::{
    InstanceId, NodeId,
    ledger::{Assignment, ShardRole},
    time::UnixMillis,
};

use super::balance::{CLAIM_MS, Group, Member, Slot, Slots, balance};

const STEP_MS: u64 = 250;

const ASK_MS: u64 = 1000;

const ALIVE_MS: u64 = 10_000;

const REPORT_MS: u64 = 2000;

const NODES: u128 = 4;

const SEEDS: u64 = 40;

#[derive(Default)]
struct Program {
    replaces: Option<InstanceId>,

    leaving: bool,

    // It keeps what it has, and asks and claims nothing.
    hung: bool,

    // It says that it is ready for shards, and claims none.
    broken: bool,

    asked_at: Option<u64>,

    list: BTreeMap<u32, (ShardRole, Option<UnixMillis>)>,

    // When it has the state of each shard.
    loaded: BTreeMap<u32, u64>,

    ready: BTreeSet<u32>,
}

#[derive(Default)]
struct Cluster {
    now: u64,

    next: u128,

    followers: usize,

    updating: bool,

    programs: BTreeMap<InstanceId, Program>,

    slots: Slots,

    // Whose claim each shard has, which the leader hears of later.
    claims: BTreeMap<u32, InstanceId>,

    // How often each shard got another holder.
    moves: BTreeMap<u32, u32>,
}

impl Cluster {
    fn new(shards: u32, replicas: usize, followers: usize) -> Self {
        let mut cluster = Self {
            followers,
            ..Self::default()
        };
        for number in 0..shards {
            cluster.add_shard(number, None);
        }

        for _ in 0..replicas {
            cluster.start(None);
        }
        cluster
    }

    fn add_shard(&mut self, number: u32, parent: Option<u32>) {
        let slot = Slot {
            parent,
            current: true,
            claimable: true,
            ..Slot::default()
        };
        self.slots.insert(number, slot);
    }

    fn start(&mut self, replaces: Option<InstanceId>) -> InstanceId {
        self.next += 1;
        let id = InstanceId::from_uuid(Uuid::from_u128(self.next));
        let program = Program {
            replaces,
            ..Program::default()
        };
        self.programs.insert(id, program);
        id
    }

    fn kill(&mut self, id: InstanceId) {
        self.programs.remove(&id);
    }

    fn group(&self) -> Group {
        let members = self
            .programs
            .iter()
            .filter(|(_, program)| {
                program
                    .asked_at
                    .is_some_and(|asked| self.now - asked < ALIVE_MS)
            })
            .map(|(id, program)| {
                let place = id.as_uuid().as_u128() % NODES;
                let member = Member {
                    node: NodeId::from_uuid(Uuid::from_u128(place + 1)),
                    zone: Some((place % 2).to_string()),
                    ready: program.ready.clone(),
                    leaving: program.leaving,
                    replaces: program.replaces,
                };
                (*id, member)
            })
            .collect();
        Group {
            members,
            followers: self.followers,
            updating: self.updating,
        }
    }

    fn step(&mut self) {
        self.now += STEP_MS;
        let now = UnixMillis::from_ms(self.now);
        if self.now.is_multiple_of(REPORT_MS) {
            for (number, slot) in &mut self.slots {
                slot.claimant = self.claims.get(number).copied();
            }
        }

        let before: BTreeMap<u32, Assignment> = self
            .slots
            .iter()
            .map(|(number, slot)| (*number, slot.assignment.clone()))
            .collect();
        let group = self.group();
        balance(&group, &mut self.slots, now);
        for (number, slot) in &self.slots {
            let old = before.get(number).and_then(|old| old.holder);
            if old.is_some() && old != slot.assignment.holder {
                *self.moves.entry(*number).or_default() += 1;
            }
        }

        self.run_programs(now);
    }

    fn run_programs(&mut self, now: UnixMillis) {
        for (id, program) in &mut self.programs {
            if program.hung {
                continue;
            }

            let list: BTreeMap<_, _> = self
                .slots
                .iter()
                .filter_map(|(number, slot)| {
                    let role = slot.assignment.role(*id)?;
                    Some((*number, (role, slot.assignment.release_by)))
                })
                .collect();
            if list != program.list || program.asked_at.is_none_or(|at| self.now - at >= ASK_MS) {
                program.asked_at = Some(self.now);
                program.list = list;
            }

            program
                .loaded
                .retain(|number, _| program.list.contains_key(number));
            for number in program.list.keys() {
                program
                    .loaded
                    .entry(*number)
                    .or_insert_with(|| self.now + 1000 + u64::from(number % 3) * 1000);
            }
            program.ready = program
                .loaded
                .iter()
                .filter(|(_, at)| **at <= self.now)
                .map(|(number, _)| *number)
                .collect();
            if program.broken {
                continue;
            }

            self.claims
                .retain(|number, holder| holder != id || holds(&program.list, *number));
            for (number, (role, release_by)) in &program.list {
                let taken = self.claims.get(number).is_some_and(|holder| holder != id);
                let waits = taken && release_by.is_some_and(|by| !by.reached_by(now));
                if *role == ShardRole::Hold && !waits {
                    self.claims.insert(*number, *id);
                }
            }
        }
    }

    fn run(&mut self, ms: u64) {
        for _ in 0..ms / STEP_MS {
            self.step();
        }
    }

    // What is wrong once nothing has happened for a while.
    fn fault(&self) -> Option<String> {
        let live: BTreeMap<_, _> = self
            .programs
            .iter()
            .filter(|(_, program)| !program.hung && !program.broken && !program.leaving)
            .collect();
        let mut holds: BTreeMap<_, usize> = live.keys().map(|id| (**id, 0)).collect();
        for (number, slot) in &self.slots {
            let assignment = &slot.assignment;
            let Some(count) = assignment.holder.and_then(|holder| holds.get_mut(&holder)) else {
                return Some(format!("shard {number} has no live holder: {assignment:?}"));
            };
            *count += 1;
            if self.claims.get(number) != assignment.holder.as_ref() {
                return Some(format!("shard {number} isn't claimed by its holder"));
            }

            let others = self.group().members.len() - 1;
            if assignment.followers.len() != self.followers.min(others) {
                return Some(format!(
                    "shard {number} has other followers: {assignment:?}"
                ));
            }
        }

        let most = holds.values().max().copied().unwrap_or_default();
        let fewest = holds.values().min().copied().unwrap_or_default();
        (most > fewest + 1).then(|| format!("holders have {fewest} to {most} shards"))
    }
}

fn holds(list: &BTreeMap<u32, (ShardRole, Option<UnixMillis>)>, number: u32) -> bool {
    list.get(&number)
        .is_some_and(|(role, _)| *role == ShardRole::Hold)
}

// Each replica is replaced by one that starts beside it, and gives its shards to
// that one before it stops.
#[test]
fn test_update_moves_each_shard_once() -> Result {
    for (replicas, followers) in [(1, 1), (3, 0), (3, 1), (3, 2), (5, 2)] {
        let mut cluster = Cluster::new(17, replicas, followers);
        cluster.run(120_000);
        assert_eq!(cluster.fault(), None);

        cluster.moves.clear();
        cluster.updating = true;
        let old: Vec<_> = cluster.programs.keys().copied().collect();
        for old in old {
            let new = cluster.start(Some(old));
            cluster.run(ASK_MS);
            cluster.programs.get_mut(&old).ok_or("no old one")?.leaving = true;
            cluster.run(30_000);
            assert!(!cluster.claims.values().any(|holder| *holder == old));
            assert!(
                cluster
                    .slots
                    .values()
                    .all(|slot| slot.assignment.role(old).is_none())
            );
            cluster.kill(old);
            cluster.programs.get_mut(&new).ok_or("no new one")?.replaces = None;
        }
        cluster.updating = false;
        cluster.run(30_000);
        assert_eq!(cluster.fault(), None);
        assert_eq!(cluster.moves.len(), 17);
        assert!(
            cluster.moves.values().all(|moves| *moves == 1),
            "{:?}",
            cluster.moves
        );
    }
    Ok(())
}

// A follower that is ready takes over from a replica that died, and one that says
// it is ready but claims nothing doesn't keep the shard.
#[test]
fn test_failed_holder_is_replaced() -> Result {
    let mut cluster = Cluster::new(1, 3, 1);
    cluster.run(20_000);
    let slot = &cluster.slots[&0].assignment;
    let holder = slot.holder.ok_or("no holder")?;
    let follower = *slot.followers.first().ok_or("no follower")?;
    cluster
        .programs
        .get_mut(&follower)
        .ok_or("no follower")?
        .broken = true;
    cluster.kill(holder);
    cluster.step();
    assert_eq!(cluster.slots[&0].assignment.holder, Some(follower));

    cluster.run(CLAIM_MS + 2 * STEP_MS);
    let third = cluster.slots[&0].assignment.holder;
    assert!(third.is_some_and(|third| third != follower));
    cluster.run(10_000);
    assert_eq!(cluster.claims.get(&0), third.as_ref());
    Ok(())
}

#[test]
fn test_children_start_with_replicas_of_their_parent() {
    let mut cluster = Cluster::new(3, 3, 1);
    cluster.run(60_000);
    let parent = cluster.slots[&1].assignment.clone();
    for child in [3, 4] {
        cluster.add_shard(child, Some(1));
    }
    if let Some(slot) = cluster.slots.get_mut(&1) {
        slot.current = false;
    }
    cluster.step();
    assert!(!cluster.slots.contains_key(&1));
    for child in [3, 4] {
        let assignment = &cluster.slots[&child].assignment;
        assert_eq!(
            (assignment.holder, &assignment.followers),
            (parent.holder, &parent.followers)
        );
    }
}

// Whatever happens, once it is over, each shard is claimed by a replica that lives.
#[test]
fn test_shards_find_live_replicas() -> Result {
    for seed in 1..=SEEDS {
        let mut rng = Rng::new(seed);
        let mut cluster = Cluster::new(8, 4, 1 + usize::try_from(seed % 2)?);
        let mut shards = 8;
        for _ in 0..20 {
            let ids: Vec<_> = cluster.programs.keys().copied().collect();
            let picked = ids[rng.index(ids.len())];
            match rng.below(6) {
                0 if ids.len() > 2 => cluster.kill(picked),
                1 if ids.len() > 2 => {
                    if let Some(program) = cluster.programs.get_mut(&picked) {
                        program.hung = !program.hung;
                    }
                }
                2 => {
                    if let Some(program) = cluster.programs.get_mut(&picked) {
                        program.leaving = !program.leaving;
                    }
                }
                3 => {
                    cluster.start(None);
                }
                4 => {
                    let ended = *cluster.slots.keys().next().ok_or("no shard")?;
                    if let Some(slot) = cluster.slots.get_mut(&ended) {
                        slot.current = false;
                    }

                    for _ in 0..2 {
                        cluster.add_shard(shards, Some(ended));
                        shards += 1;
                    }
                }
                _ => {}
            }
            cluster.run(rng.below(16) * 1000);
        }

        for program in cluster.programs.values_mut() {
            program.hung = false;
            program.leaving = false;
        }
        cluster.run(120_000);
        if let Some(fault) = cluster.fault() {
            return Err(format!("seed {seed}: {fault}").into());
        }
    }
    Ok(())
}
