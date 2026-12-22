use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records, target::Target};
use capsid_model::{
    AttemptId, DesiredState, InstanceId, OperationKind, ReplicaId, RequestId, RevisionId,
    WorkloadId,
    drain::Mode,
    placement::Blocked,
    publication::PublicationTarget,
    run::State as RunState,
    time::UnixMillis,
    workload::{
        Lifecycle, Migration, Replica, Revision, Rollout, Selection, State, UpdatePhase,
        UpdateSettings, Workload,
    },
};
use capsid_protocol::secrets::OnChange;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, drain,
        instances::{self, get_intent, update_intent},
        scripts::refuse_managed,
        workload_sources,
        workloads::{
            Request, budget, cleanup_request, created,
            deploy::insert_revision,
            find, handover, manual_stop, progress, revision,
            scaling::{self, increment, reconcile_slots, start_rollout, validate_count},
            update_workload,
        },
    },
    named,
    receipts::{self, RequestKind},
};

const INSERT_WORKLOAD_LAUNCH: &str =
    "INSERT INTO workload_launches (request, workload, revision) VALUES (?1, ?2, ?3)";

pub(crate) fn insert_launch(
    connection: &Connection,
    workload: WorkloadId,
    selected: &Selection,
) -> Result<()> {
    records::execute(
        connection,
        INSERT_WORKLOAD_LAUNCH,
        params![selected.run_request, workload, selected.revision],
    )?;
    Ok(())
}

// Puts a replica whose rollout aborts back on the instance it had, and
// cancels the candidate.
fn restore_previous(
    tx: &Connection,
    replica: &mut Replica,
    rollout: &Rollout,
    now: UnixMillis,
) -> Result<()> {
    if replica.run_request == rollout.selection.run_request {
        replica.generation = rollout.previous_generation;
        replica.revision = rollout.previous.revision;
        replica.run_request = rollout.previous.run_request;
        replica.state = State::Bound {
            instance: rollout.previous_instance,
        };
    }

    if let Some(mut intent) = get_intent(tx, rollout.selection.run_request)?
        && matches!(intent.state, RunState::Pending { .. })
    {
        intent.state = RunState::Cancelled;
        update_intent(tx, &intent, now)?;
    }

    if let Some(created) = created(tx, rollout.selection.run_request)?
        && created.desired != DesiredState::Absent
    {
        cleanup_request(
            tx,
            created.id,
            rollout.cancel_stop,
            OperationKind::Stop,
            now,
        )?;
    }
    Ok(())
}

// Aborts a replica's rollout that has not yet stopped the instance it
// replaces; one already retiring finishes.
pub(crate) fn abort_rollout(
    tx: &Connection,
    replica: &mut Replica,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    let Some(rollout) = replica.rollout.clone() else {
        return Ok(());
    };
    if !matches!(
        rollout.phase,
        UpdatePhase::Preparing { .. }
            | UpdatePhase::Starting { .. }
            | UpdatePhase::Switching
            | UpdatePhase::Draining { .. }
    ) || !matches!(replica.state, State::Bound { .. })
    {
        return Ok(());
    }

    restore_previous(tx, replica, &rollout, now)?;
    replica.rollout = Some(Rollout {
        phase: UpdatePhase::Aborting {
            reason: reason.to_owned(),
        },
        ..rollout
    });
    Ok(())
}

pub(crate) fn begin_rollout(
    tx: &Connection,
    workload: &mut Workload,
    replica_id: ReplicaId,
    selected: Selection,
    settings: UpdateSettings,
    wall: UnixMillis,
) -> Result<()> {
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| replica.id == replica_id)
        .ok_or_else(|| StoreError::conflict("replica is no longer owned by this workload"))?;
    let State::Bound { instance } = replica.state else {
        return Err(StoreError::conflict("service has no serving instance"));
    };
    insert_launch(tx, workload.id, &selected)?;
    workload.revision = selected.revision;
    replica.rollout = Some(Rollout {
        migration: None,
        generation: workload.template_generation,
        previous_generation: replica.generation,
        selection: selected,
        previous: Selection {
            revision: replica.revision,
            run_request: replica.run_request,
        },
        previous_instance: instance,
        settings,
        phase: UpdatePhase::Preparing { blocked: None },
        stop: RequestId::new(),
        remove: RequestId::new(),
        cancel_stop: RequestId::new(),
        cancel_remove: RequestId::new(),
    });
    update_workload(tx, workload, wall)
}

// Replaces each workload's replicas one at a time, as a rollout of the same
// template does, when its revision restarts on a new revision of `secret`.
pub(crate) fn restart_for_secret(
    tx: &Connection,
    workloads: &[WorkloadId],
    secret: &str,
    wall: UnixMillis,
) -> Result<()> {
    for id in workloads {
        let mut workload = find(tx, *id)?;
        if workload.state != Lifecycle::Active {
            continue;
        }

        let current = revision(tx, workload.revision)?;
        if !current.spec.launch.secrets.bindings().any(|binding| {
            binding.secret.as_str() == secret
                && binding.follows()
                && binding.on_change == OnChange::Restart
        }) {
            continue;
        }

        renew_revision(tx, &mut workload, &current)?;
        start_rollout(tx, &mut workload, wall)?;
        update_workload(tx, &workload, wall)?;
    }
    Ok(())
}

// Moves a workload to a new revision of `current`'s spec that runs the same
// image, for a rollout that replaces every replica.
pub(crate) fn renew_revision(
    tx: &Connection,
    workload: &mut Workload,
    current: &Revision,
) -> Result<()> {
    let next = RevisionId::new();
    insert_revision(tx, workload.project, next, workload.id, &current.spec)?;
    workload_sources::carry(tx, current.id, &revision(tx, next)?)?;
    workload.revision = next;
    workload.template_generation = increment(workload.template_generation)?;
    workload.generation = increment(workload.generation)?;
    Ok(())
}

fn migration_blocked(connection: &Connection, workload: &Workload) -> Result<bool> {
    if workload.job.is_some()
        || workload.system
        || workload.state != Lifecycle::Active
        || workload.replicas.iter().any(|r| {
            r.rollout
                .as_ref()
                .is_some_and(|rollout| !rollout.phase.terminal())
                || matches!(r.state, State::Retiring { .. } | State::Deleting { .. })
        })
    {
        return Ok(true);
    }

    let definition = revision(connection, workload.revision)?;
    Ok(definition.spec.launch.has_exclusive_storage()
        || !workload.managed_publications() && !definition.spec.launch.published_ports.is_empty())
}

struct MigrationTarget {
    replica: ReplicaId,

    cause: Migration,
}

fn migration_target(
    connection: &Connection,
    workload: &Workload,
    wall: UnixMillis,
) -> Result<Option<MigrationTarget>> {
    // The holder of the workload's ledger moves after the others.
    let holder = handover::holder(connection, workload)?;
    let mut order: Vec<&Replica> = workload.replicas.iter().collect();
    order.sort_by_key(|replica| handover::holds(replica, holder));
    for replica in order {
        if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            continue;
        }

        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = instances::find(connection, instance)?;
        let node = instance.worker;
        let Some(cause) = drain::draining(connection, node)? else {
            continue;
        };
        let Some(policy) = drain::policy(connection, node)? else {
            continue;
        };
        if matches!(policy.mode, Mode::Draining { deadline } if wall >= deadline)
            || instance.desired != DesiredState::Running
            || instance.spec.has_exclusive_storage()
            || manual_stop(connection, &instance)?
        {
            continue;
        }

        if replica.rollout.as_ref().is_some_and(|rollout| {
            rollout.migration.as_ref() == Some(&cause)
                && matches!(rollout.phase, UpdatePhase::Failed { .. })
        }) {
            continue;
        }

        return Ok(Some(MigrationTarget {
            replica: replica.id,
            cause,
        }));
    }
    Ok(None)
}

fn start_node_migration(tx: &Connection, workload: &mut Workload, wall: UnixMillis) -> Result<()> {
    if migration_blocked(tx, workload)? {
        return Ok(());
    }

    let Some(MigrationTarget { replica, cause }) = migration_target(tx, workload, wall)? else {
        return Ok(());
    };
    begin_rollout(
        tx,
        workload,
        replica,
        Selection {
            revision: workload.revision,
            run_request: RequestId::new(),
        },
        workload.update.clone(),
        wall,
    )?;
    if let Some(rollout) = workload
        .replicas
        .iter_mut()
        .find(|r| r.id == replica)
        .and_then(|r| r.rollout.as_mut())
    {
        rollout.migration = Some(cause);
    }

    update_workload(tx, workload, wall)
}

pub(crate) fn retire_selected(
    tx: &Connection,
    workload: &mut Workload,
    target: &PublicationTarget,
    now: UnixMillis,
) -> Result<()> {
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| {
            replica.state
                == State::Bound {
                    instance: target.instance,
                }
                && replica.revision == target.revision
        })
        .ok_or_else(|| StoreError::conflict("selected idle replica is no longer current"))?;
    let instance = instances::find(tx, target.instance)?;
    if instance.attempt != target.attempt || instance.desired != DesiredState::Running {
        return Err(StoreError::conflict(
            "selected idle attempt is no longer current",
        ));
    }
    scaling::retire(tx, replica, workload.update.drain_timeout_ms, now)
}

pub(crate) fn scale_in_transaction(
    tx: &Connection,
    workload: &mut Workload,
    replicas: u16,
    busy: &BTreeMap<AttemptId, u32>,
    wall: UnixMillis,
) -> Result<()> {
    if workload.state != Lifecycle::Active || workload.job.is_some() || workload.system {
        return Err(StoreError::conflict(
            "only active services can scale; finite jobs use explicit retry, and system workloads follow their workers",
        ));
    }

    let template = revision(tx, workload.revision)?;
    validate_count(replicas, &template.spec)?;
    if workload.desired_replicas != replicas {
        workload.generation = increment(workload.generation)?;
    }

    workload.desired_replicas = replicas;
    scaling::retire_excess(tx, workload, busy, wall)?;
    reconcile_slots(tx, workload, wall)?;
    start_rollout(tx, workload, wall)?;
    update_workload(tx, workload, wall)?;
    Ok(())
}

impl ControllerStore {
    pub fn reconcile_workload(&mut self, id: WorkloadId, wall: UnixMillis) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if workload.state != Lifecycle::Active || workload.job.is_some() {
            return Ok(());
        }

        scaling::retire_unavailable(&tx, &mut workload, wall)?;
        reconcile_slots(&tx, &mut workload, wall)?;
        start_rollout(&tx, &mut workload, wall)?;
        progress::revert(&tx, &mut workload, wall)?;
        start_node_migration(&tx, &mut workload, wall)?;
        budget::mark(&tx, &mut workload)?;
        update_workload(&tx, &workload, wall)?;
        tx.commit()
    }

    pub fn promote_workload(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        id: RequestId,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            |old: Request| match old {
                Request::Promote {
                    target: original,
                    workload,
                } if target.matches(&workload, &original) => Some(workload),
                _ => None,
            },
        )?;
        if let Some(workload) = replayed {
            return find(&tx, workload);
        }

        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        refuse_managed(&workload)?;
        progress::track(&tx, &mut workload, wall)?;
        progress::promote(&mut workload, wall)?;
        start_rollout(&tx, &mut workload, wall)?;
        update_workload(&tx, &workload, wall)?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Workload,
            id,
            &Request::Promote {
                target: target.to_string(),
                workload: workload.id,
            },
        )?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn set_workload_traffic(
        &mut self,
        target: impl Into<Target<WorkloadId>>,
        percent: u8,
        wall: UnixMillis,
    ) -> Result<Workload> {
        let target = target.into();
        let tx = self.connection.write()?;
        let mut workload = named::find_named::<Workload>(&tx, self.scope, &target)?;
        refuse_managed(&workload)?;
        progress::track(&tx, &mut workload, wall)?;
        progress::set_traffic(&mut workload, percent)?;
        update_workload(&tx, &workload, wall)?;
        tx.commit()?;
        Ok(workload)
    }

    pub fn advance_rollout(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &Rollout,
        phase: UpdatePhase,
        promote: Option<InstanceId>,
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if workload.state != Lifecycle::Active {
            return Ok(());
        }

        let Some(replica) = workload
            .replicas
            .iter_mut()
            .find(|replica| replica.id == replica_id)
        else {
            return Ok(());
        };
        if replica.rollout.as_ref() != Some(expected)
            || !matches!(replica.state, State::Bound { .. })
        {
            return Ok(());
        }

        if let UpdatePhase::Aborting { .. } = &phase {
            restore_previous(&tx, replica, expected, wall)?;
        }

        if let Some(instance) = promote {
            replica.generation = expected.generation;
            replica.revision = expected.selection.revision;
            replica.run_request = expected.selection.run_request;
            replica.state = State::Bound { instance };
        }

        replica.rollout = Some(Rollout {
            phase,
            ..expected.clone()
        });
        update_workload(&tx, &workload, wall)?;
        tx.commit()
    }

    pub fn observe_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &State,
        state: State,
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if workload.state != Lifecycle::Active && state != State::Removed {
            return Ok(());
        }

        if let Some(replica) = workload
            .replicas
            .iter_mut()
            .find(|replica| replica.id == replica_id)
            && &replica.state == expected
            && replica.state != state
        {
            replica.state = state;
            replica.blocked = None;
            update_workload(&tx, &workload, wall)?;
        }

        tx.commit()
    }

    pub fn block_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        blocked: Option<Blocked>,
        wall: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut workload = find(&tx, id)?;
        if workload.state == Lifecycle::Active
            && let Some(replica) = workload
                .replicas
                .iter_mut()
                .find(|replica| replica.id == replica_id)
            && replica.state == State::Pending
            && replica.blocked != blocked
        {
            replica.blocked = blocked;
            update_workload(&tx, &workload, wall)?;
        }

        tx.commit()
    }
}
