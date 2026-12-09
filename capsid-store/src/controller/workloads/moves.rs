use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, ObservedState, RequestId,
    relocation::Relocation,
    time::UnixMillis,
    workload::{Kind, Lifecycle, Placement, State, Workload},
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore,
    workloads::{
        created, find_by_id, revision,
        rollout::renew_revision,
        scaling::{add_replica, retire},
        update_workload,
    },
};

const WORKLOAD_LAUNCH_EXISTS_BY_REQUEST: &str =
    "SELECT EXISTS(SELECT 1 FROM workload_launches WHERE request = ?1)";

// Whether a service's replica can move with its volumes: a stateful
// service's, or a single-replica service's with named volumes, placed on the
// cluster, with no rollout in progress, whose replica runs, or whose worker
// was lost.
pub(crate) fn check_movable(
    connection: &Connection,
    workload: &Workload,
    instance: &Instance,
    lost: bool,
) -> Result<()> {
    let definition = revision(connection, workload.revision)?;
    if workload.job.is_some() || definition.spec.kind == Kind::Job {
        return Err(StoreError::conflict(
            "a job's run cannot move; retry the job instead",
        ));
    }

    if workload.state != Lifecycle::Active {
        return Err(StoreError::conflict("the service is being removed"));
    }

    if workload.system {
        return Err(StoreError::conflict(
            "a system workload's replica belongs to its worker and does not move",
        ));
    }

    if (definition.mounts.is_empty() && !definition.spec.stateful())
        || instance.spec.mounts.is_empty()
    {
        return Err(StoreError::conflict(
            "a service without volumes moves by draining its worker",
        ));
    }

    if !matches!(definition.spec.placement, Placement::Cluster(_)) {
        return Err(StoreError::conflict(
            "only a service placed on the cluster can move",
        ));
    }

    // Named volumes belong to the one replica that mounts them; a stateful
    // workload's replicas each own theirs.
    if workload.desired_replicas > 1 && !definition.spec.stateful() {
        return Err(StoreError::conflict(
            "only a single-replica service with named volumes can move",
        ));
    }

    if workload.replicas.iter().any(|replica| {
        replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| !rollout.phase.terminal())
            || replica.revision != workload.revision
    }) {
        return Err(StoreError::conflict(
            "the service's rollout must finish before it moves",
        ));
    }

    if !workload.replicas.iter().any(|replica| {
        replica.state
            == State::Bound {
                instance: instance.id,
            }
    }) {
        return Err(StoreError::conflict(
            "the instance is not the service's serving replica",
        ));
    }

    if !lost
        && (instance.desired != DesiredState::Running
            || !matches!(instance.observed, ObservedState::Running { .. }))
    {
        return Err(StoreError::conflict("the service's replica is not running"));
    }
    Ok(())
}

impl ControllerStore {
    // Points the service at its moved volumes: a revision with the same
    // template resolves named volumes to their new allocations, the replica
    // on the old worker retires, and a replica with its ordinal, launched
    // under the move's replacement request, takes its place. Claims resolve
    // by name at launch, so a stateful workload keeps its revision and its
    // other replicas. Repeating it does nothing.
    pub fn remap_service(&mut self, record: &Relocation, wall: UnixMillis) -> Result<()> {
        let id = record
            .workload
            .ok_or_else(|| StoreError::conflict("the move is not a service's"))?;
        let tx = self.connection.write()?;
        if records_launch(&tx, record)? {
            return Ok(());
        }

        let mut workload = find_by_id(&tx, id)?;
        if workload.state != Lifecycle::Active {
            return Err(StoreError::conflict("the service is being removed"));
        }

        let current = revision(&tx, workload.revision)?;
        if !current.mounts.is_empty() {
            renew_revision(&tx, &mut workload, &current)?;
        }

        let drain_timeout_ms = workload.update.drain_timeout_ms;
        let replica = workload
            .replicas
            .iter_mut()
            .find(|replica| {
                replica.state
                    == State::Bound {
                        instance: record.instance,
                    }
            })
            .ok_or_else(|| StoreError::conflict("the moved replica no longer serves"))?;
        retire(&tx, replica, drain_timeout_ms)?;
        // The replacement keeps the ordinal, whose volumes moved with it.
        let ordinal = replica.ordinal;
        add_replica(
            &tx,
            &mut workload,
            record.replacement_request,
            Some(ordinal),
        )?;
        update_workload(&tx, &workload, wall)?;
        tx.commit()?;
        Ok(())
    }

    // The instance a workload launched for a request, once it exists.
    pub fn find_created_instance(&self, request: RequestId) -> Result<Option<Instance>> {
        created(&self.connection, request)
    }
}

fn records_launch(connection: &Connection, record: &Relocation) -> Result<bool> {
    records::exists(
        connection,
        WORKLOAD_LAUNCH_EXISTS_BY_REQUEST,
        [record.replacement_request],
    )
}
