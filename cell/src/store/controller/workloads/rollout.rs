use cell_model::{
    DesiredState, InstanceId, OperationKind, ReplicaId, RequestId, WorkloadId,
    publication::PublicationTarget,
    time::UnixMillis,
    workload::{
        Lifecycle, Migration, Placement, Rollout, Selection, State, UpdatePhase, UpdateSettings,
        Workload,
    },
};
use rusqlite::{Connection, Transaction, params};

use super::{
    ControllerStore, StoreError, cleanup_request, created, find_by_id, manual_stop, revision, save,
    scaling::{self, increment, reconcile_slots, start_rollout, validate_count},
};
use crate::{
    drain::Mode,
    reason,
    runs::RunState,
    store::controller::{drain, find_instance, find_intent, save_intent},
};

pub(crate) fn insert_launch(
    connection: &Connection,
    workload: WorkloadId,
    selected: &Selection,
) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO workload_launches (request, workload, revision) VALUES (?1, ?2, ?3)",
        params![selected.run_request, workload, selected.revision],
    )?;
    Ok(())
}

pub(crate) fn begin_rollout(
    connection: &Connection,
    workload: &mut Workload,
    replica_id: ReplicaId,
    selected: Selection,
    settings: UpdateSettings,
) -> Result<(), StoreError> {
    let replica = workload
        .replicas
        .iter_mut()
        .find(|replica| replica.id == replica_id)
        .ok_or_else(|| {
            StoreError::Conflict("replica is no longer owned by this workload".into())
        })?;
    let State::Bound { instance } = replica.state else {
        return Err(StoreError::Conflict(
            "service has no serving instance".into(),
        ));
    };
    insert_launch(connection, workload.id, &selected)?;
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
    save(connection, workload)
}

fn migration_blocked(connection: &Connection, workload: &Workload) -> Result<bool, StoreError> {
    if workload.job.is_some()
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
    Ok(
        !matches!(definition.spec.placement, Placement::Cluster { .. })
            || definition.spec.launch.has_exclusive_storage()
            || !workload.managed_publications()
                && !definition.spec.launch.published_ports.is_empty(),
    )
}

struct MigrationTarget {
    replica: ReplicaId,

    cause: Migration,
}

fn migration_target(
    connection: &Connection,
    workload: &Workload,
    now: UnixMillis,
) -> Result<Option<MigrationTarget>, StoreError> {
    for replica in &workload.replicas {
        if replica.revision != workload.revision
            || replica.generation != workload.template_generation
        {
            continue;
        }

        let State::Bound { instance } = replica.state else {
            continue;
        };
        let instance = find_instance(connection, instance)?;
        let Some(node) = instance.worker else {
            continue;
        };
        let Some(cause) = drain::draining(connection, node)? else {
            continue;
        };
        let Some(policy) = drain::policy(connection, node)? else {
            continue;
        };
        if matches!(policy.mode, Mode::Draining { deadline_ms } if now.reached(deadline_ms))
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

fn start_node_migration(
    connection: &Connection,
    workload: &mut Workload,
    now: UnixMillis,
) -> Result<(), StoreError> {
    if migration_blocked(connection, workload)? {
        return Ok(());
    }

    let Some(MigrationTarget { replica, cause }) = migration_target(connection, workload, now)?
    else {
        return Ok(());
    };
    begin_rollout(
        connection,
        workload,
        replica,
        Selection {
            revision: workload.revision,
            run_request: RequestId::new(),
        },
        workload.update.clone(),
    )?;
    if let Some(rollout) = workload
        .replicas
        .iter_mut()
        .find(|r| r.id == replica)
        .and_then(|r| r.rollout.as_mut())
    {
        rollout.migration = Some(cause);
    }

    save(connection, workload)
}

pub(crate) fn retire_selected(
    tx: &Transaction<'_>,
    workload: &mut Workload,
    target: &PublicationTarget,
) -> Result<(), StoreError> {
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
        .ok_or_else(|| StoreError::Conflict("selected idle replica is no longer current".into()))?;
    let instance = find_instance(tx, target.instance)?;
    if instance.attempt != target.attempt || instance.desired != DesiredState::Running {
        return Err(StoreError::Conflict(
            "selected idle attempt is no longer current".into(),
        ));
    }
    scaling::retire(tx, replica, workload.update.drain_timeout_ms)
}

pub(crate) fn scale_in_transaction(
    tx: &Transaction<'_>,
    workload: &mut Workload,
    replicas: u16,
) -> Result<(), StoreError> {
    if workload.state != Lifecycle::Active || workload.job.is_some() {
        return Err(StoreError::Conflict(
            "only active services can scale; finite jobs use explicit retry".into(),
        ));
    }

    let template = revision(tx, workload.revision)?;
    validate_count(replicas, template.spec.launch.has_exclusive_storage())?;
    if workload.desired_replicas != replicas {
        workload.generation = increment(workload.generation)?;
    }

    workload.desired_replicas = replicas;
    reconcile_slots(tx, workload)?;
    start_rollout(tx, workload)?;
    save(tx, workload)?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn reconcile_workload(
        &mut self,
        id: WorkloadId,
        now: UnixMillis,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state != Lifecycle::Active || workload.job.is_some() {
            return Ok(());
        }

        scaling::retire_unavailable(&tx, &mut workload)?;
        reconcile_slots(&tx, &mut workload)?;
        start_rollout(&tx, &mut workload)?;
        start_node_migration(&tx, &mut workload, now)?;
        save(&tx, &workload)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn advance_rollout(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &Rollout,
        phase: UpdatePhase,
        promote: Option<InstanceId>,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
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
            if replica.run_request == expected.selection.run_request {
                replica.generation = expected.previous_generation;
                replica.revision = expected.previous.revision;
                replica.run_request = expected.previous.run_request;
                replica.state = State::Bound {
                    instance: expected.previous_instance,
                };
            }

            if let Some(mut intent) = find_intent(&tx, expected.selection.run_request)?
                && matches!(intent.state, RunState::Pending { .. })
            {
                intent.state = RunState::Cancelled;
                save_intent(&tx, &intent)?;
            }
            if let Some(created) = created(&tx, expected.selection.run_request)?
                && created.desired != DesiredState::Absent
            {
                cleanup_request(&tx, created.id, expected.cancel_stop, OperationKind::Stop)?;
            }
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
        save(&tx, &workload)?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn observe_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        expected: &State,
        state: State,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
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
            save(&tx, &workload)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub(crate) fn block_replica(
        &mut self,
        id: WorkloadId,
        replica_id: ReplicaId,
        reason: Option<String>,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut workload = find_by_id(&tx, id)?;
        if workload.state == Lifecycle::Active
            && let Some(replica) = workload
                .replicas
                .iter_mut()
                .find(|replica| replica.id == replica_id)
            && replica.state == State::Pending
        {
            let reason = reason.map(|reason| reason::truncate(&reason));
            if replica.blocked != reason {
                replica.blocked = reason;
                save(&tx, &workload)?;
            }
        }

        tx.commit()?;
        Ok(())
    }
}
