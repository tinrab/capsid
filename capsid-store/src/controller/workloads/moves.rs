use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, ObservedState, VolumeId, WorkloadId,
    workload::{Kind, Lifecycle, Revision, State, Workload},
};
use rusqlite::{Connection, params};

use crate::controller::workloads::revision;

const REVISIONS: &str = "SELECT record FROM workload_revisions WHERE workload = ?1";

const UPDATE_REVISION: &str = "UPDATE workload_revisions SET record = ?2 WHERE id = ?1";

// Whether a service's replica can move with its volumes: a stateful
// service's, or a single-replica service's with named volumes, placed on the
// cluster, with no rollout in progress, whose replica runs or is `settled`:
// asleep, or on a lost worker. One without volumes moves only asleep, since a
// running one is replaced by another.
pub(crate) fn check_movable(
    connection: &Connection,
    workload: &Workload,
    instance: &Instance,
    settled: bool,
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

    if instance.spec.mounts.is_empty() && !instance.asleep() {
        return Err(StoreError::conflict(
            "a service without volumes moves by draining its worker",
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

    if !settled
        && (instance.desired != DesiredState::Running
            || !matches!(instance.observed, ObservedState::Running { .. }))
    {
        return Err(StoreError::conflict("the service's replica is not running"));
    }
    Ok(())
}

// Whether the workload still wants the replica that moves, and as it is.
pub(crate) fn check_bound(workload: &Workload, instance: InstanceId) -> Result<()> {
    if workload.state != Lifecycle::Active {
        return Err(StoreError::conflict("the service is being removed"));
    }

    let settled = workload.replicas.iter().any(|replica| {
        replica.state == State::Bound { instance }
            && replica
                .rollout
                .as_ref()
                .is_none_or(|rollout| rollout.phase.terminal())
    });
    if !settled {
        return Err(StoreError::conflict(
            "the service replaced the replica while it moved",
        ));
    }
    Ok(())
}

// Points a service's revisions at the volumes that took the place of others,
// as `(old, new)`. Claims resolve by name and need nothing.
pub(crate) fn remap_mounts(
    tx: &Connection,
    workload: WorkloadId,
    pairs: &[(VolumeId, VolumeId)],
) -> Result<()> {
    for mut revision in records::list::<Revision>(tx, REVISIONS, [workload])? {
        let before = revision.mounts.clone();
        for mount in &mut revision.mounts {
            if let Some((_, new)) = pairs.iter().find(|(old, _)| *old == mount.volume) {
                mount.volume = *new;
            }
        }

        if revision.mounts != before {
            records::execute(
                tx,
                UPDATE_REVISION,
                params![revision.id, records::encode(&revision)?],
            )?;
        }
    }
    Ok(())
}
