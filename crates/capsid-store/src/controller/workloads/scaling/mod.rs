use std::{cmp::Reverse, collections::BTreeMap};

use capsid_database::{Result, StoreError};
use capsid_model::{
    AttemptId, DesiredState, Instance, Name, ObservedState, OperationKind, PublishedPort,
    ReplicaId, RequestId,
    failure::Retirement,
    placement::Blocked,
    restart::Phase,
    time::UnixMillis,
    workload::{
        DesiredSelection, FailoverPolicy, Kind, Lifecycle, MAX_OWNED_REPLICAS, MAX_REPLICAS,
        Replica, RetirementPhase, Revision, Selection, State, Template, UpdateStrategy, Workload,
    },
};
use rusqlite::Connection;

use crate::{
    controller::{
        failure,
        instances::{self, cancel_intent, get_created, update_instance},
        leaving, ledgers, placement, relocations, saves,
        volumes::spares,
        workloads::{
            budget, cleanup_request, find_revision, get_owner, manual_stop, progress,
            rollout::{begin_rollout, insert_launch},
            update_workload,
        },
    },
    conversion::to_u16,
};

pub(crate) fn desired(workload: &Workload) -> DesiredSelection {
    DesiredSelection {
        revision: workload.revision,
        replicas: workload.desired_replicas,
        generation: workload.generation,
        template_generation: workload.template_generation,
    }
}

pub(crate) fn increment(value: u64) -> Result<u64> {
    value
        .checked_add(1)
        .ok_or_else(|| StoreError::conflict("workload generation exhausted"))
}

// Volumes and workspace writers belong to one replica at a time.
fn check_exclusive(count: u16, template: &Template) -> Result<()> {
    if count > 1 && template.launch.has_exclusive_storage() {
        return Err(StoreError::conflict(
            "exclusive volumes and workspace writers permit at most one replica",
        ));
    }
    Ok(())
}

pub(crate) fn validate_count(count: u16, template: &Template) -> Result<()> {
    if count > MAX_REPLICAS {
        return Err(StoreError::invalid(format!(
            "service replicas must be 0..{MAX_REPLICAS}"
        )));
    }

    check_exclusive(count, template)?;
    if count > 1 && template.sleeps() {
        return Err(StoreError::conflict(
            "a service with sleep_after_ms, a standby, or memory_reserve_mib has at most one replica",
        ));
    }
    Ok(())
}

pub(crate) fn validate_template_change(
    connection: &Connection,
    workload: &Workload,
    current: &Template,
    next: &Template,
    count: u16,
) -> Result<()> {
    if workload.state != Lifecycle::Active
        || workload.job.is_some()
        || next.kind == Kind::Job
        || current.kind != next.kind
    {
        return Err(StoreError::conflict(
            "finite job definitions are immutable; retry the pinned job or deploy a new declaration",
        ));
    }

    if current.tcp != next.tcp {
        return Err(StoreError::conflict(
            "the limits of published ports are immutable; remove and redeploy the service to change them",
        ));
    }

    if !PublishedPort::same_bindings(
        &current.launch.published_ports,
        &next.launch.published_ports,
    ) {
        return Err(StoreError::conflict(
            "service host bindings cannot change during an update; remove and redeploy to select new bindings",
        ));
    }

    check_exclusive(count, next)?;
    if workload
        .replicas
        .iter()
        .any(|replica| replica.active_rollout().is_some())
    {
        return Err(StoreError::conflict(
            "another service rollout is in progress",
        ));
    }

    for replica in &workload.replicas {
        if let State::Bound { instance } = replica.state {
            let instance = instances::find(connection, instance)?;
            if instance.desired == DesiredState::Absent {
                return Err(StoreError::conflict("serving instance is being removed"));
            }

            if manual_stop(connection, &instance)? {
                return Err(StoreError::conflict(
                    "service was manually stopped; explicitly start it before updating",
                ));
            }
            if (instance.spec.has_exclusive_storage() || next.launch.has_exclusive_storage())
                && next.effective_update().strategy != UpdateStrategy::StopBeforeStart
            {
                return Err(StoreError::conflict(
                    "exclusive volumes and workspace writers require update.strategy = 'stop_before_start'",
                ));
            }
        }
    }
    Ok(())
}

// What takes the place of a replica on a worker that is out of reach.
struct Replacement {
    definition: Revision,

    generation: u64,

    failover: FailoverPolicy,
}

impl Replacement {
    // Why `replica`, which runs `instance`, keeps its place for now.
    fn hindrance(
        &self,
        connection: &Connection,
        replica: &Replica,
        instance: &Instance,
    ) -> Result<Option<&'static str>> {
        let definition = &self.definition;
        let rebuilds = instance.spec.rebuild.is_some() && definition.mounts.is_empty();
        let has_volumes = !instance.spec.mounts.is_empty() || !definition.mounts.is_empty();
        let pinned = has_volumes && !rebuilds;
        // A lost worker stopped its executions itself, and so did one whose host
        // goes down; nothing there can be retained or waited for.
        let lost = failure::lost(connection, instance.worker)?;
        let leaving = leaving::get(connection, instance.worker)?.is_some();
        let ended = lost || leaving;
        let lapsed = saves::takeover::lapsed(connection, instance)?;
        let reason = if relocations::under_way(connection, instance.id)?.is_some() {
            "worker unavailable: the replica moves to another worker"
        } else if lost && pinned {
            "worker lost: the replica comes back through a move that restores its volumes"
        } else if pinned {
            "worker unavailable: local volumes remain pinned to their original node"
        } else if rebuilds && leaving && !lost {
            "worker unavailable: the replica waits for its host, which has its volumes, to start again"
        } else if rebuilds && instance.spec.leased() && !lapsed {
            "worker lost: the replica may run until its lease ends"
        } else if rebuilds && !lost && !lapsed && self.failover != FailoverPolicy::Retain {
            "worker unavailable: the replica started before failover was set, so nothing says that it has stopped"
        } else if !rebuilds
            && (instance.spec.has_exclusive_storage()
                || definition.spec.launch.has_exclusive_storage())
        {
            "worker unavailable: workspace writer requires confirmed fencing before replacement"
        } else if !ended && instance.desired != DesiredState::Running
            || manual_stop(connection, instance)?
        {
            "worker unavailable: manually stopped or retained execution is not replaced"
        } else if definition.spec.launch.placement.node.is_some() {
            "worker unavailable: the workload is pinned to it"
        } else if replica.revision != definition.id || replica.generation != self.generation {
            "worker unavailable: resolve the pending template change before replacement"
        } else if replica.active_rollout().is_some() {
            "worker unavailable: existing rollout retains replacement and cleanup ownership"
        } else if !ended && self.failover == FailoverPolicy::Retain {
            "worker unavailable: retaining the original execution until it reconnects"
        } else {
            return Ok(None);
        };
        Ok(Some(reason))
    }
}

// Why another worker may have to run what `instance` ran. One whose host goes
// down keeps what sleeps there, and what no other worker can take.
fn absence(connection: &Connection, instance: &Instance) -> Result<Option<Retirement>> {
    if let Some(loss) = failure::unavailable(connection, instance.worker)? {
        return Ok(Some(loss));
    }

    let leaving = leaving::get(connection, instance.worker)?
        .filter(|worker| worker.others && instance.observed.ended() && instance.sleep.is_none());
    Ok(leaving.map(|worker| Retirement {
        node: worker.node,
        incident: worker.incident,
    }))
}

pub(crate) fn retire_unavailable(
    connection: &Connection,
    workload: &mut Workload,
    now: UnixMillis,
) -> Result<()> {
    // A system replica belongs to its worker; `reconcile_system` retires it
    // once the worker is lost, and nothing replaces it elsewhere.
    if workload.system {
        return Ok(());
    }

    let replacement = Replacement {
        definition: find_revision(connection, workload.revision)?,
        generation: workload.template_generation,
        failover: workload.failover,
    };
    let mut room = MAX_OWNED_REPLICAS.saturating_sub(workload.replicas.len());
    for replica in &mut workload.replicas {
        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = instances::find(connection, instance)?;
        let Some(cause) = absence(connection, &instance)? else {
            if replica.failure.take().is_some() {
                replica.blocked = None;
            }

            continue;
        };
        replica.failure = Some(cause);
        let blocked = match replacement.hindrance(connection, replica, &instance)? {
            None if room == 0 => {
                Some("worker unavailable: retained replica cleanup has reached the ownership bound")
            }
            hindrance => hindrance,
        };
        if let Some(reason) = blocked {
            replica.blocked = Some(Blocked::new(reason, None));
            continue;
        }

        if instance.spec.rebuild.is_some() {
            abandon_volumes(connection, &mut workload.claimed, &instance, now)?;
        }

        retire(connection, replica, workload.update.drain_timeout_ms, now)?;
        replica.blocked = Some(Blocked::new(
            "worker unavailable: replacement proceeds while old execution awaits removal proof",
            None,
        ));
        room -= 1;
    }
    Ok(())
}

// Leaves the volumes of `instance` behind, so that the next replica with its
// ordinal gets empty ones.
fn abandon_volumes(
    connection: &Connection,
    claimed: &mut BTreeMap<Name, BTreeMap<u16, u32>>,
    instance: &Instance,
    now: UnixMillis,
) -> Result<()> {
    for owner in spares::abandon(connection, instance, now)? {
        let had = claimed.entry(owner.claim).or_default();
        had.entry(owner.ordinal).or_insert(1);
    }
    Ok(())
}

// Has another replica with empty volumes take the place of the one that ran
// `instance`, which has ended. Answers whether it could.
pub(crate) fn start_empty(
    connection: &Connection,
    instance: &Instance,
    now: UnixMillis,
) -> Result<bool> {
    let Some(mut workload) = get_owner(connection, instance.id)? else {
        return Ok(false);
    };
    let bound = State::Bound {
        instance: instance.id,
    };
    let room = workload.replicas.len() < MAX_OWNED_REPLICAS;
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| replica.state == bound && replica.active_rollout().is_none());
    let Some(replica) = replica.filter(|_| room) else {
        return Ok(false);
    };
    retire(connection, replica, workload.update.drain_timeout_ms, now)?;
    abandon_volumes(connection, &mut workload.claimed, instance, now)?;
    update_workload(connection, &workload, now)?;
    Ok(true)
}

pub(crate) fn retire(
    connection: &Connection,
    replica: &mut Replica,
    drain_timeout_ms: u64,
    now: UnixMillis,
) -> Result<()> {
    replica.state = State::Retiring {
        stop: RequestId::new(),
        remove: RequestId::new(),
        drain_timeout_ms,
        phase: RetirementPhase::Withdrawing,
    };
    for launch in replica.retirement_launches() {
        if let Some(mut instance) = get_created(connection, launch.run)? {
            if instance.restart.phase != Phase::Disabled {
                instance.restart.phase = Phase::Suspended;
                update_instance(connection, &instance, now)?;
            }
            // A sleeping one gives up its checkpoint first (`remove_launch`).
            if instance.desired != DesiredState::Absent
                && instance.sleep.is_none()
                && !matches!(instance.observed, ObservedState::Running { .. })
            {
                cleanup_request(
                    connection,
                    instance.id,
                    launch.stop,
                    OperationKind::Stop,
                    now,
                )?;
            }
        }

        cancel_intent(connection, launch.run, now)?;
    }
    Ok(())
}

pub(crate) fn active(replica: &Replica) -> bool {
    !matches!(
        replica.state,
        State::Retiring { .. } | State::Deleting { .. } | State::Removed
    )
}

// How much a scale down wants to keep a replica, by the first field that
// differs.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Preference {
    // Its worker isn't going away.
    staying: bool,

    healthy: bool,

    // No rollout of it is under way.
    settled: bool,

    // The shards of ledgers that it holds.
    shards: u64,

    load: u32,

    ordinal: Reverse<u16>,
}

// For a stateful workload the ordinals alone decide.
fn preference(
    connection: &Connection,
    replica: &Replica,
    stateful: bool,
    busy: &BTreeMap<AttemptId, u32>,
) -> Result<Preference> {
    let ordinal = Reverse(replica.ordinal);
    if stateful {
        return Ok(Preference {
            staying: true,
            healthy: true,
            settled: true,
            shards: 0,
            load: 0,
            ordinal,
        });
    }

    let instance = get_created(connection, replica.run_request)?;
    let staying = match &instance {
        Some(instance) => !placement::leaving(connection, instance.worker)?,
        None => true,
    };
    Ok(Preference {
        staying,
        healthy: instance.as_ref().is_some_and(Instance::serves_traffic),
        settled: replica.active_rollout().is_none(),
        shards: match &instance {
            Some(instance) => ledgers::held_shards(connection, instance.id)?,
            None => 0,
        },
        load: instance
            .and_then(|instance| busy.get(&instance.attempt).copied())
            .unwrap_or_default(),
        ordinal,
    })
}

// Retires the replicas past the desired count: those on workers that are going
// away first, then unhealthy and unsettled ones, then those that hold the
// fewest shards and carry the least. For a stateful workload it is the highest
// ordinals, so that the ordinals left are 0 to N - 1 and keep their volumes.
pub(crate) fn retire_excess(
    connection: &Connection,
    workload: &mut Workload,
    busy: &BTreeMap<AttemptId, u32>,
    now: UnixMillis,
) -> Result<()> {
    let stateful = find_revision(connection, workload.revision)?
        .spec
        .stateful();
    let mut candidates = Vec::new();
    for (index, replica) in workload
        .replicas
        .iter()
        .enumerate()
        .filter(|(_, replica)| active(replica))
    {
        candidates.push((preference(connection, replica, stateful, busy)?, index));
    }

    candidates.sort();
    let excess = candidates
        .len()
        .saturating_sub(usize::from(workload.desired_replicas));
    for (_, index) in candidates.into_iter().take(excess) {
        retire(
            connection,
            &mut workload.replicas[index],
            workload.update.drain_timeout_ms,
            now,
        )?;
    }
    Ok(())
}

fn free_ordinal(workload: &Workload) -> Result<u16> {
    (0..=to_u16(MAX_OWNED_REPLICAS, "replica ordinals")?)
        .find(|ordinal| {
            // A replacement takes over the ordinal of a retiring replica,
            // so the application sees a stable identity such as `db-0`.
            workload
                .replicas
                .iter()
                .filter(|replica| {
                    !matches!(
                        replica.state,
                        State::Retiring { .. } | State::Deleting { .. }
                    )
                })
                .all(|replica| replica.ordinal != *ordinal)
        })
        .ok_or_else(|| StoreError::busy("replica ordinal capacity is full"))
}

// Adds a pending replica with `ordinal`, or with the lowest free one.
pub(crate) fn add_replica(
    connection: &Connection,
    workload: &mut Workload,
    run_request: RequestId,
    ordinal: Option<u16>,
) -> Result<()> {
    let ordinal = match ordinal {
        Some(ordinal) => ordinal,
        None => free_ordinal(workload)?,
    };
    let replica = Replica {
        failure: None,
        id: ReplicaId::new(),
        generation: workload.template_generation,
        ordinal,
        node: None,
        revision: workload.revision,
        run_request,
        state: State::Pending,
        blocked: None,
        rollout: None,
    };
    insert_launch(
        connection,
        workload.id,
        &Selection {
            revision: replica.revision,
            run_request: replica.run_request,
        },
    )?;
    workload.replicas.push(replica);
    Ok(())
}

pub(crate) fn reconcile_slots(
    connection: &Connection,
    workload: &mut Workload,
    now: UnixMillis,
) -> Result<()> {
    if workload.job.is_none() {
        workload
            .replicas
            .retain(|replica| replica.state != State::Removed);
    }

    for replica in &mut workload.replicas {
        if matches!(replica.state, State::Pending | State::Failed { .. })
            && replica.generation != workload.template_generation
        {
            retire(connection, replica, workload.update.drain_timeout_ms, now)?;
        }
    }

    // A system workload's replicas follow its workers, in `reconcile_system`.
    if workload.system {
        return Ok(());
    }

    retire_excess(connection, workload, &BTreeMap::new(), now)?;
    let count = workload
        .replicas
        .iter()
        .filter(|replica| active(replica))
        .count();
    let add = usize::from(workload.desired_replicas).saturating_sub(count);
    if workload.replicas.len() + add > MAX_OWNED_REPLICAS {
        return Err(StoreError::busy(
            "waiting for replica cleanup before admitting more incarnations",
        ));
    }

    for _ in 0..add {
        add_replica(connection, workload, RequestId::new(), None)?;
    }
    Ok(())
}

// Starts replica rollouts to the current template generation, as many as
// the update allows at once: `max_parallel`, or one for stop-before-start,
// and no more than the canaries until the update is promoted. A paused,
// failed, or reverting update starts none.
pub(crate) fn start_rollout(
    connection: &Connection,
    workload: &mut Workload,
    now: UnixMillis,
) -> Result<()> {
    if workload.job.is_some() || workload.state != Lifecycle::Active {
        return Ok(());
    }

    progress::track(connection, workload, now)?;
    let halted = workload
        .update_status
        .as_ref()
        .is_some_and(|status| status.state.halted());
    let retiring = workload.replicas.iter().any(|replica| {
        matches!(
            replica.state,
            State::Retiring { .. } | State::Deleting { .. }
        )
    });
    if halted || retiring {
        return Ok(());
    }

    for replica in eligible_for_rollout(connection, workload)? {
        begin_rollout(
            connection,
            workload,
            replica,
            Selection {
                revision: workload.revision,
                run_request: RequestId::new(),
            },
            workload.update.clone(),
            None,
            now,
        )?;
    }
    Ok(())
}

// How many rollouts may start now: what `max_parallel` leaves, capped by the
// canaries until the update is promoted.
fn rollout_room(workload: &Workload) -> usize {
    let generation = workload.template_generation;
    let settings = &workload.update;
    let running = workload
        .replicas
        .iter()
        .filter(|replica| replica.active_rollout().is_some())
        .count();
    let parallel = match settings.strategy {
        UpdateStrategy::StopBeforeStart if !workload.system => 1,
        UpdateStrategy::StopBeforeStart | UpdateStrategy::Rolling => {
            usize::from(settings.max_parallel)
        }
    };
    let room = parallel.saturating_sub(running);
    let promoted = workload
        .update_status
        .as_ref()
        .is_some_and(|status| status.promoted);
    if settings.canary == 0 || promoted {
        return room;
    }

    let started = workload
        .replicas
        .iter()
        .filter(|replica| active(replica) && replica.targets(generation))
        .count();
    room.min(usize::from(settings.canary).saturating_sub(started))
}

// The bound replicas on an older generation that may roll out now.
fn eligible_for_rollout(connection: &Connection, workload: &Workload) -> Result<Vec<ReplicaId>> {
    let room = rollout_room(workload);
    // A rollout that stops a ready replica before replacing it spends the
    // workload's disruption budget.
    let mut spare = match workload.update.strategy {
        UpdateStrategy::StopBeforeStart => {
            budget::allowance(connection, workload)?.map(|allowance| allowance.spare())
        }
        UpdateStrategy::Rolling => None,
    };

    // A stateful workload updates its highest ordinal first.
    let mut order: Vec<&Replica> = workload.replicas.iter().collect();
    if find_revision(connection, workload.revision)?
        .spec
        .stateful()
    {
        order.sort_by_key(|replica| Reverse(replica.ordinal));
    }

    let mut eligible = Vec::new();
    for replica in order {
        if eligible.len() == room {
            break;
        }

        if replica.targets(workload.template_generation) {
            continue;
        }

        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = instances::find(connection, instance)?;
        if instance.desired == DesiredState::Absent || manual_stop(connection, &instance)? {
            continue;
        }

        if let Some(spare) = &mut spare
            && budget::instance_ready(connection, &instance)?
        {
            if *spare == 0 {
                continue;
            }

            *spare -= 1;
        }

        eligible.push(replica.id);
    }
    Ok(eligible)
}

#[cfg(test)]
mod tests;
