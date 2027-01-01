use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use capsid_core::{millis, units::SECOND_MS};
use capsid_database::{Result, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, NodeId, ObservedState, PendingReason, SleepReason,
    load::Shortage,
    placement::{Class, Kind, Priority},
    time::UnixMillis,
};
use capsid_placement::{
    Candidate, Resident, Standing,
    relief::{self, Giver},
    reservation::SUPERVISOR_MEMORY_MIB,
};

use crate::{
    controller::{
        ControllerStore, durables, instances::update_instance, management, placement, relocations,
        waiting::Waiting,
    },
    scope::Scope,
};

const LIST_STALLS: &str = "
    SELECT record FROM instances
    WHERE node = ?1 AND state <> 'removed' AND (
        json_extract(record, '$.stalled_since') IS NOT NULL
        OR attempt IN (SELECT value FROM json_each(?2))
    )";

const LIST_RESERVING: &str = "
    SELECT record FROM instances
    WHERE state <> 'removed' AND node IN (SELECT value FROM json_each(?1)) AND (
        json_extract(record, '$.spec.resources.memory_reserve_mib') IS NOT NULL
        OR json_extract(record, '$.observed.reason') = 'memory_capacity'
    )
    ORDER BY rowid";

// A sandbox that nobody used for this long makes room before a busy one.
const IDLE_MS: u64 = 15 * SECOND_MS;

// With no `sleep_after_ms`, a sandbox may work without anybody calling it, so it
// counts as busy from this much of one CPU, in thousandths.
const IDLE_CPU_MILLI: u32 = 100;

// How long a busy sandbox runs before it makes room again, and how long one
// that had to sleep waits before another busy one makes room for it.
const TURN_DELAY: Duration = Duration::from_mins(1);

// Sleeps on one disk slow each other down.
const MAX_LEAVING: usize = 3;

// A sandbox to put to sleep, or to move away, so that others get its memory.
#[derive(Debug)]
pub struct Yielding {
    pub instance: Instance,

    pub reason: SleepReason,
}

// One that makes room already.
struct Leaving {
    node: NodeId,

    freed_mib: u64,

    // What of that it had beyond its reserve.
    granted_mib: u64,

    // Its worker may not have reported yet that the memory is free.
    asleep: bool,
}

// The sandboxes that reserve less memory than their size, on the workers that
// promise theirs more than once.
#[derive(Default)]
struct Reserving {
    instances: BTreeMap<InstanceId, Instance>,

    // The highest priority of what each worker has no memory to start.
    starting: BTreeMap<NodeId, Priority>,

    givers: BTreeMap<NodeId, Vec<Giver>>,

    leaving: BTreeMap<InstanceId, Leaving>,

    // Those of `leaving` that still have to be told.
    yielding: Vec<Yielding>,
}

impl Reserving {
    fn leaving(&self, node: NodeId) -> impl Iterator<Item = &Leaving> {
        self.leaving
            .values()
            .filter(move |leaving| leaving.node == node && !leaving.asleep)
    }

    // What each sandbox has beyond the memory it reserved.
    fn granted_mib(&self) -> BTreeMap<InstanceId, u64> {
        self.givers
            .values()
            .flatten()
            .map(|giver| (giver.id, giver.granted_mib))
            .chain(
                self.leaving
                    .iter()
                    .map(|(id, leaving)| (*id, leaving.granted_mib)),
            )
            .collect()
    }

    // Takes those of `sleepers` that may leave `node` now.
    fn send(&mut self, node: NodeId, sleepers: Vec<InstanceId>) {
        let room = MAX_LEAVING.saturating_sub(self.leaving(node).count());
        let givers = self.givers.entry(node).or_default();
        for id in sleepers.into_iter().take(room) {
            let Some(index) = givers.iter().position(|giver| giver.id == id) else {
                continue;
            };
            let giver = givers.remove(index);
            self.leaving.insert(
                id,
                Leaving {
                    node,
                    freed_mib: giver.freed_mib(),
                    granted_mib: giver.granted_mib,
                    asleep: false,
                },
            );
            self.yielding
                .extend(self.instances.get(&id).map(|instance| Yielding {
                    instance: instance.clone(),
                    reason: if giver.idle_since.is_some() {
                        SleepReason::Pressure
                    } else {
                        SleepReason::Displaced
                    },
                }));
        }
    }
}

impl ControllerStore {
    // Keeps since when sandboxes on `node` stand still for want of memory.
    pub fn report_shortage(
        &mut self,
        node: NodeId,
        shortage: &Shortage,
        now: UnixMillis,
    ) -> Result<()> {
        let attempts: Vec<_> = shortage.stalled.keys().collect();
        let stalls: Vec<Instance> = records::list(
            &self.connection,
            LIST_STALLS,
            (node, records::encode(&attempts)?),
        )?;
        let changed: Vec<Instance> = stalls
            .into_iter()
            .filter_map(|instance| {
                let stalled_since = shortage.stalled.get(&instance.attempt).copied();
                (instance.stalled_since != stalled_since).then_some(Instance {
                    stalled_since,
                    ..instance
                })
            })
            .collect();
        if changed.is_empty() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        for instance in &changed {
            update_instance(&tx, instance, now)?;
        }
        tx.commit()
    }

    // Who makes room now: on each worker whose sandboxes lack memory, and where
    // something waits that would fit if they slept.
    pub fn yielding(
        &self,
        candidates: &[Candidate],
        now: UnixMillis,
        instant: Instant,
    ) -> Result<Vec<Yielding>> {
        let commits = self.commits();
        let loads = commits.loads();
        let overcommitted: Vec<&Candidate> = candidates
            .iter()
            .filter(|candidate| candidate.report.capacity.room().overcommits())
            .collect();
        let shortages: BTreeMap<NodeId, Shortage> = overcommitted
            .iter()
            .map(|candidate| (candidate.node, loads.shortage(candidate.node, instant)))
            .collect();
        let waiting = if overcommitted.is_empty() {
            Vec::new()
        } else {
            self.waiting.short_of_memory(now)
        };
        if waiting.is_empty() && shortages.values().all(|shortage| shortage.missing_mib == 0) {
            return Ok(Vec::new());
        }

        let mut reserving = self.reserving(&shortages, now, instant)?;
        for (&node, shortage) in &shortages {
            let freed: u64 = reserving
                .leaving(node)
                .map(|leaving| leaving.freed_mib)
                .sum();
            let missing_mib = shortage.missing_mib.saturating_sub(freed);
            if missing_mib > 0
                && let Some(givers) = reserving.givers.get(&node)
            {
                let starting = reserving.starting.get(&node).copied();
                let sleepers = relief::give_way(givers, missing_mib, starting);
                reserving.send(node, sleepers);
            }
        }

        self.make_room(&waiting, &mut reserving, &overcommitted, now)?;
        Ok(reserving.yielding)
    }

    fn reserving(
        &self,
        shortages: &BTreeMap<NodeId, Shortage>,
        now: UnixMillis,
        instant: Instant,
    ) -> Result<Reserving> {
        let commits = self.commits();
        let loads = commits.loads();
        let nodes: Vec<_> = shortages.keys().collect();
        let instances: Vec<Instance> =
            records::list(&self.connection, LIST_RESERVING, [records::encode(&nodes)?])?;
        let mut reserving = Reserving::default();
        for instance in instances {
            let (node, attempt) = (instance.worker, instance.attempt);
            if instance.desired == DesiredState::Running
                && matches!(
                    instance.observed,
                    ObservedState::Pending {
                        reason: Some(PendingReason::MemoryCapacity),
                        ..
                    }
                )
            {
                let starting = reserving.starting.entry(node).or_default();
                *starting = instance.spec.priority.max(*starting);
                continue;
            }

            // Only what its worker reported lately, which also sees when a sandbox
            // is gone.
            let Some(usage) = loads.usage(node, attempt, instant) else {
                continue;
            };
            let reserved_mib = u64::from(instance.spec.resources.reserved_memory_mib());
            let granted_mib =
                u64::from(usage.memory_mib).saturating_sub(reserved_mib + SUPERVISOR_MEMORY_MIB);
            if instance.desired != DesiredState::Running {
                reserving.leaving.insert(
                    instance.id,
                    Leaving {
                        node,
                        freed_mib: reserved_mib + granted_mib,
                        granted_mib,
                        asleep: instance.observed.ended(),
                    },
                );
            } else if let Some(busy) = loads.busy_at(attempt, instant)
                && self.may_yield(&instance)?
            {
                let stalled_since = shortages
                    .get(&node)
                    .and_then(|shortage| shortage.stalled.get(&attempt).copied());
                let idle = stalled_since.is_none()
                    && millis(now.duration_since(busy)) >= IDLE_MS
                    && (instance.spec.sleep_after_ms.is_some() || usage.cpu_milli < IDLE_CPU_MILLI);
                reserving.givers.entry(node).or_default().push(Giver {
                    id: instance.id,
                    priority: instance.spec.priority,
                    idle_since: idle.then_some(busy),
                    stalled_since,
                    fresh: loads.awake_for(attempt, instant) < TURN_DELAY,
                    reserved_mib,
                    granted_mib,
                });
            }

            reserving.instances.insert(instance.id, instance);
        }
        Ok(reserving)
    }

    // A durable sandbox stops by its class's rules.
    fn may_yield(&self, instance: &Instance) -> Result<bool> {
        let connection = &self.connection;
        Ok(matches!(instance.observed, ObservedState::Running { .. })
            && instance.sleep.is_none()
            && instance.handover.is_none()
            && instance.spec.resources.burst_memory_mib() > 0
            && relocations::moving(connection, instance.id)?.is_none()
            && !management::busy(connection, instance.id)?
            && !durables::holds(connection, instance)?)
    }

    // Finds who sleeps for those that wait, in the order in which they get room.
    fn make_room(
        &self,
        waiting: &[&Waiting],
        reserving: &mut Reserving,
        overcommitted: &[&Candidate],
        now: UnixMillis,
    ) -> Result<()> {
        if waiting.is_empty() || reserving.givers.is_empty() {
            return Ok(());
        }

        let granted = reserving.granted_mib();
        let mut inputs = placement::survey(&self.connection, overcommitted.iter().copied(), now)?;
        for resident in &mut inputs.residents {
            resident.granted_mib = resident
                .id
                .and_then(|id| granted.get(&id).copied())
                .unwrap_or_default();
        }

        for entry in waiting {
            let leaving: BTreeSet<InstanceId> = reserving.leaving.keys().copied().collect();
            let presses = entry.purpose.kind == Kind::Wake
                && entry.purpose.class == Class::Urgent
                && now.duration_since(entry.since) >= TURN_DELAY;
            inputs.storage_node = entry.storage_node;
            let request = entry.request();
            let Some(relief) =
                relief::make_room(&inputs, &request, &reserving.givers, &leaving, presses)
            else {
                continue;
            };
            reserving.send(relief.node, relief.sleepers);
            // The next one needs room beside it.
            inputs.residents.push(Resident {
                id: None,
                worker: relief.node,
                project: entry.project,
                workload: entry.workload,
                budget: None,
                demand: entry.demand.clone(),
                granted_mib: 0,
                standing: Standing::Fixed,
            });
        }
        Ok(())
    }

    // Puts one that yields to sleep.
    pub fn yield_memory(&mut self, yielding: &Yielding, now: UnixMillis) -> Result<()> {
        let instance = &yielding.instance;
        self.in_scope(Scope::Project(instance.project), |store| {
            store.send_to_sleep(instance, yielding.reason, now)
        })
    }
}
