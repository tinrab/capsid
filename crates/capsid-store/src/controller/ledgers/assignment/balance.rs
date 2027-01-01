// Which replica of a service holds each shard of a ledger, and which follow it.
// Replicas that are gone lose their shards at once, those that are to stop give
// them away while they still serve, and otherwise as little as possible moves.

use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
};

use capsid_core::units::SECOND_MS;
use capsid_model::{InstanceId, NodeId, ledger::Assignment, time::UnixMillis};

// How long a replica has to claim a shard that it should hold.
pub(crate) const CLAIM_MS: u64 = 10 * SECOND_MS;

// How long the new holder of a shard waits for the release of the one before.
const RELEASE_MS: u64 = 5 * SECOND_MS;

// The shards of one ledger that move at a time, since each new holder first
// loads the state of its shard.
const MAX_MOVES: usize = 8;

// A replica that serves, and that asked for its shards a moment ago.
#[derive(Debug, Clone)]
pub(crate) struct Member {
    pub(crate) node: NodeId,

    pub(crate) zone: Option<String>,

    // The shards whose state it has.
    pub(crate) ready: BTreeSet<u32>,

    // It is to stop, so others take its shards.
    pub(crate) leaving: bool,

    // The instance that this one replaces in an update. Until it has, it gets
    // what that one had, and nothing else that another could take.
    pub(crate) replaces: Option<InstanceId>,
}

#[derive(Debug, Clone)]
pub(crate) struct Group {
    pub(crate) members: BTreeMap<InstanceId, Member>,

    // How many follow each shard, as far as there are others.
    pub(crate) followers: usize,

    // Replicas are being replaced, which moves enough shards.
    pub(crate) updating: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct Slot {
    pub(crate) parent: Option<u32>,

    // One that ended stays only until its children have what it had.
    pub(crate) current: bool,

    // Whose claim it has, as its sequencer last reported.
    pub(crate) claimant: Option<InstanceId>,

    // Its sequencer takes calls, so a holder that doesn't claim it is at fault.
    pub(crate) claimable: bool,

    pub(crate) assignment: Assignment,
}

pub(crate) type Slots = BTreeMap<u32, Slot>;

impl Group {
    fn stays(&self, instance: InstanceId) -> bool {
        self.members
            .get(&instance)
            .is_some_and(|member| !member.leaving)
    }

    fn ready(&self, instance: InstanceId, shard: u32) -> bool {
        self.members
            .get(&instance)
            .is_some_and(|member| member.ready.contains(&shard))
    }

    // The one that replaces `instance` in an update, once that one leaves.
    fn heir(&self, instance: InstanceId) -> Option<InstanceId> {
        if self.stays(instance) {
            return None;
        }
        self.members
            .iter()
            .find(|(_, member)| member.replaces == Some(instance) && !member.leaving)
            .map(|(heir, _)| *heir)
    }
}

// How many shards each member has, those that are to come included.
#[derive(Default)]
struct Load {
    holds: BTreeMap<InstanceId, usize>,

    follows: BTreeMap<InstanceId, usize>,

    // Members that didn't claim a shard they were to hold.
    suspects: BTreeSet<InstanceId>,
}

impl Load {
    fn of(slots: &Slots) -> Self {
        let mut load = Self::default();
        for slot in slots.values() {
            let assignment = &slot.assignment;
            if let Some(holder) = assignment.next.or(assignment.holder) {
                *load.holds.entry(holder).or_default() += 1;
            }

            for follower in &assignment.followers {
                *load.follows.entry(*follower).or_default() += 1;
            }

            load.suspects.extend(&assignment.passed);
        }
        load
    }

    fn holds(&self, instance: InstanceId) -> usize {
        self.holds.get(&instance).copied().unwrap_or_default()
    }

    fn follows(&self, instance: InstanceId) -> usize {
        self.follows.get(&instance).copied().unwrap_or_default()
    }

    fn moved(&mut self, from: Option<InstanceId>, to: InstanceId) {
        if let Some(from) = from {
            let held = self.holds.entry(from).or_default();
            *held = held.saturating_sub(1);
        }

        *self.holds.entry(to).or_default() += 1;
    }
}

pub(crate) fn balance(group: &Group, slots: &mut Slots, now: UnixMillis) {
    inherit(group, slots);
    slots.retain(|_, slot| slot.current);
    for slot in slots.values_mut() {
        observe(group, slot, now);
    }

    let mut load = Load::of(slots);
    for (number, slot) in slots.iter_mut() {
        if slot.assignment.holder.is_none()
            && let Some(holder) = successor(group, &load, *number, slot)
        {
            slot.assignment.holder = Some(holder);
            slot.assignment
                .followers
                .retain(|follower| *follower != holder);
            load.moved(None, holder);
        }
    }

    leave(group, &mut load, slots);
    even_out(group, &mut load, slots);
    for (number, slot) in slots.iter_mut() {
        hand_over(group, *number, slot, now);
        follow(group, &mut load, *number, slot);
    }
}

// The children of a shard that ended start with its replicas, which have their
// state already.
fn inherit(group: &Group, slots: &mut Slots) {
    let numbers: Vec<u32> = slots.keys().copied().collect();
    for number in numbers {
        let Some(parent) = slots
            .get(&number)
            .filter(|slot| slot.assignment == Assignment::default())
            .and_then(|slot| slots.get(&slot.parent?))
            .filter(|parent| !parent.current && parent.assignment != Assignment::default())
            .map(|parent| parent.assignment.clone())
        else {
            continue;
        };
        let Some(slot) = slots.get_mut(&number) else {
            continue;
        };
        // Whoever split the parent claimed the children first.
        let claimant = slot.claimant.filter(|claimant| group.stays(*claimant));
        let holder = claimant.or(parent.holder);
        slot.assignment = Assignment {
            holder,
            followers: parent
                .followers
                .into_iter()
                .chain(parent.holder)
                .filter(|follower| Some(*follower) != holder)
                .collect(),
            passed: parent.passed,
            ..Assignment::default()
        };
    }
}

// Drops the members that are gone, and a holder that doesn't claim the shard.
fn observe(group: &Group, slot: &mut Slot, now: UnixMillis) {
    let assignment = &mut slot.assignment;
    let lives = |instance: &InstanceId| group.members.contains_key(instance);
    assignment.passed.retain(lives);
    assignment.followers.retain(lives);
    assignment.next = assignment.next.filter(|next| group.stays(*next));
    let Some(holder) = assignment.holder else {
        return;
    };
    if !lives(&holder) {
        vacate(assignment);
        return;
    }

    if slot.claimant == Some(holder) {
        assignment.release_by = None;
        assignment.unclaimed_since = None;
        return;
    }

    let waits =
        slot.claimant.is_some() && assignment.release_by.is_some_and(|by| !by.reached_by(now));
    if waits || !slot.claimable {
        assignment.unclaimed_since = None;
        return;
    }

    let since = *assignment.unclaimed_since.get_or_insert(now);
    if since.after(CLAIM_MS).reached_by(now) {
        assignment.passed.retain(|passed| *passed != holder);
        assignment.passed.push(holder);
        vacate(assignment);
    }
}

fn vacate(assignment: &mut Assignment) {
    assignment.holder = None;
    assignment.next = None;
    assignment.release_by = None;
    assignment.unclaimed_since = None;
}

// Who takes a shard over that nobody holds: the replica that has its claim, or
// the best of the others. One that was passed over comes last.
fn successor(group: &Group, load: &Load, number: u32, slot: &Slot) -> Option<InstanceId> {
    let passed = |instance| {
        slot.assignment
            .passed
            .iter()
            .position(|passed| *passed == instance)
            .map_or(0, |position| position + 1)
    };
    slot.claimant
        .filter(|claimant| group.stays(*claimant) && passed(*claimant) == 0)
        .or_else(|| {
            group
                .members
                .iter()
                .filter(|(_, member)| !member.leaving)
                .min_by_key(|(instance, member)| {
                    (
                        passed(**instance),
                        load.suspects.contains(instance),
                        !member.ready.contains(&number),
                        !slot.assignment.followers.contains(instance),
                        member.replaces.is_some(),
                        load.holds(**instance),
                        load.follows(**instance),
                        **instance,
                    )
                })
                .map(|(instance, _)| *instance)
        })
}

fn moving(slots: &Slots) -> usize {
    slots
        .values()
        .filter(|slot| slot.assignment.next.is_some())
        .count()
}

// Picks who takes over from holders that are to stop. When all of them are, they
// give up their shards, so that nothing waits for a replica to take them.
fn leave(group: &Group, load: &mut Load, slots: &mut Slots) {
    if group.members.values().all(|member| member.leaving) {
        for slot in slots.values_mut() {
            vacate(&mut slot.assignment);
            slot.assignment.followers.clear();
        }
        return;
    }

    let mut moves = moving(slots);
    for (number, slot) in slots.iter_mut() {
        let Some(holder) = slot
            .assignment
            .holder
            .filter(|holder| !group.stays(*holder) && slot.assignment.next.is_none())
        else {
            continue;
        };
        if moves >= MAX_MOVES {
            return;
        }

        let heir = group
            .heir(holder)
            .filter(|heir| !load.suspects.contains(heir));
        let mut vacant = slot.clone();
        vacant.claimant = None;
        if let Some(next) = heir.or_else(|| successor(group, load, *number, &vacant)) {
            slot.assignment.next = Some(next);
            load.moved(Some(holder), next);
            moves += 1;
        }
    }
}

// Moves shards from the members with the most to those with the fewest, once
// everything else is at rest.
fn even_out(group: &Group, load: &mut Load, slots: &mut Slots) {
    if group.updating || group.members.values().any(|member| member.leaving) {
        return;
    }

    let mut moves = moving(slots);
    while moves < MAX_MOVES {
        let members = || group.members.keys().copied();
        let Some(most) = members().max_by_key(|member| load.holds(*member)) else {
            return;
        };
        let Some(fewest) = members()
            .filter(|member| !load.suspects.contains(member))
            .min_by_key(|member| load.holds(*member))
        else {
            return;
        };
        if load.holds(most) < load.holds(fewest) + 2 {
            return;
        }

        let best = slots
            .iter_mut()
            .filter(|(_, slot)| {
                slot.assignment.holder == Some(most)
                    && slot.assignment.next.is_none()
                    && slot.claimant == Some(most)
            })
            .min_by_key(|(number, slot)| {
                (
                    !group.ready(fewest, **number),
                    !slot.assignment.followers.contains(&fewest),
                    **number,
                )
            });
        let Some((_, slot)) = best else {
            return;
        };
        slot.assignment.next = Some(fewest);
        load.moved(Some(most), fewest);
        moves += 1;
    }
}

// Makes the next holder the holder once it has the shard's state.
fn hand_over(group: &Group, number: u32, slot: &mut Slot, now: UnixMillis) {
    let assignment = &mut slot.assignment;
    let Some(next) = assignment.next.take_if(|next| group.ready(*next, number)) else {
        return;
    };
    assignment.followers.retain(|follower| *follower != next);
    assignment.followers.extend(assignment.holder.replace(next));
    assignment.release_by = slot.claimant.is_some().then(|| now.after(RELEASE_MS));
    assignment.unclaimed_since = None;
}

// Chooses the followers of a shard, on other hosts and in other zones than its
// holder. Those it had stay until the new ones have its state.
fn follow(group: &Group, load: &mut Load, number: u32, slot: &mut Slot) {
    let assignment = &mut slot.assignment;
    let before = mem::take(&mut assignment.followers);
    let inherited: BTreeSet<InstanceId> = before
        .iter()
        .filter_map(|follower| group.heir(*follower))
        .collect();
    let mut nodes = BTreeSet::new();
    let mut zones = BTreeSet::new();
    if let Some(holder) = assignment
        .holder
        .and_then(|holder| group.members.get(&holder))
    {
        nodes.insert(holder.node);
        zones.insert(holder.zone.as_ref());
    }

    let mut chosen: Vec<InstanceId> = Vec::new();
    while chosen.len() < group.followers {
        let best = group
            .members
            .iter()
            .filter(|(instance, member)| {
                !member.leaving
                    && (member.replaces.is_none()
                        || before.contains(instance)
                        || inherited.contains(instance))
                    && assignment.holder != Some(**instance)
                    && !chosen.contains(instance)
            })
            .min_by_key(|(instance, member)| {
                (
                    nodes.contains(&member.node),
                    zones.contains(&member.zone.as_ref()),
                    !before.contains(instance) && !inherited.contains(instance),
                    !member.ready.contains(&number),
                    load.follows(**instance),
                    **instance,
                )
            });
        let Some((instance, member)) = best else {
            break;
        };
        nodes.insert(member.node);
        zones.insert(member.zone.as_ref());
        chosen.push(*instance);
    }

    let settled = chosen.iter().all(|follower| group.ready(*follower, number));
    let kept = before
        .iter()
        .filter(|follower| !settled && assignment.holder != Some(**follower));
    for follower in kept.chain(&assignment.next) {
        if !chosen.contains(follower) {
            chosen.push(*follower);
        }
    }

    for follower in chosen.iter().filter(|follower| !before.contains(follower)) {
        *load.follows.entry(*follower).or_default() += 1;
    }

    assignment.followers = chosen;
}
