use std::collections::HashSet;

use cell_model::{DesiredState, Instance, NodeId, VolumeId};
use rusqlite::{Connection, params};

use super::{StoreError, Transactions, WorkerJournal, agent, node};
use crate::{
    store::records,
    versions,
    volume::{
        Volume, VolumeState,
        remote::{self as protocol, Report, Snapshot},
    },
};

const UPSERT_WORKER_VOLUME: &str = "
    INSERT INTO worker_volumes (id, record) VALUES (?1, ?2)
    ON CONFLICT(id) DO UPDATE SET record = excluded.record";

const WORKER_VOLUME: &str = "SELECT record FROM worker_volumes WHERE id = ?1";

pub(crate) fn check(connection: &Connection) -> Result<(), StoreError> {
    let tx = connection.snapshot()?;
    let rows = worker_volumes(&tx)?;
    if let Some(snapshot) = head(&tx)? {
        protocol::digest(&snapshot)?;
        if node::read_identity(&tx)? != snapshot.node
            || node::read_cluster(&tx)?.map(|c| c.0) != Some(snapshot.cluster)
        {
            return Err(StoreError::Conflict(
                "worker volume catalogue has another enrolled identity".into(),
            ));
        }
        if snapshot.volumes.len() != rows.len()
            || snapshot.volumes.iter().any(|intent| {
                !rows.iter().any(|row| {
                    protocol::same_allocation(intent, row) && compatible(&intent.state, &row.state)
                })
            })
        {
            return Err(StoreError::Conflict(
                "worker volume projection differs from accepted catalogue".into(),
            ));
        }
    } else if !rows.is_empty() {
        return Err(StoreError::Conflict(
            "worker volume catalogue has no accepted head".into(),
        ));
    }
    Ok(())
}

pub(crate) fn check_worker_mounts(
    connection: &Connection,
    instance: &Instance,
    node: NodeId,
) -> Result<(), StoreError> {
    if instance.desired != DesiredState::Running || instance.spec.mounts.is_empty() {
        return Ok(());
    }

    let volumes = worker_volumes(connection)?;
    for mount in &instance.spec.mounts {
        if !volumes.iter().any(|v| {
            v.id == mount.volume && v.worker == Some(node) && v.state == VolumeState::Ready
        }) {
            return Err(StoreError::invalid(
                "application mount requires ready storage accepted on this worker",
            ));
        }
    }
    Ok(())
}

fn worker_volumes(connection: &Connection) -> Result<Vec<Volume>, StoreError> {
    records::list(
        connection,
        "SELECT record FROM worker_volumes ORDER BY id",
        [],
    )
}

fn head(connection: &Connection) -> Result<Option<Snapshot>, StoreError> {
    let head: Option<String> =
        connection.query_row("SELECT record FROM volume_head WHERE id = 1", [], |row| {
            row.get(0)
        })?;
    head.map(|head| records::decode(&head)).transpose()
}

pub(crate) fn compatible(desired: &VolumeState, actual: &VolumeState) -> bool {
    match desired {
        VolumeState::Creating => matches!(
            actual,
            VolumeState::Creating | VolumeState::Ready | VolumeState::Failed { .. }
        ),
        VolumeState::Ready => *actual == VolumeState::Ready,
        VolumeState::Failed { .. } => matches!(actual, VolumeState::Failed { .. }),
        VolumeState::Deleting => matches!(actual, VolumeState::Deleting | VolumeState::Removed),
        VolumeState::Removed => *actual == VolumeState::Removed,
    }
}

fn advances(old: &VolumeState, next: &VolumeState) -> bool {
    old == next
        || matches!(
            (old, next),
            (
                VolumeState::Creating,
                VolumeState::Ready | VolumeState::Failed { .. } | VolumeState::Deleting
            ) | (
                VolumeState::Ready | VolumeState::Failed { .. },
                VolumeState::Deleting
            ) | (VolumeState::Deleting, VolumeState::Removed)
        )
}

impl WorkerJournal {
    pub(crate) fn accept_volumes(
        &mut self,
        session: crate::cluster::sessions::Session,
        snapshot: &Snapshot,
    ) -> Result<(), StoreError> {
        protocol::digest(snapshot)?;
        let tx = self.connection.write()?;
        let cluster = node::read_cluster(&tx)?;
        let state = agent::read(&tx)?;
        if cluster.map(|c| c.0) != Some(snapshot.cluster)
            || snapshot.node != session.node
            || node::read_identity(&tx)? != session.node
            || state.agent != Some(session.agent)
            || state.controller_epoch != session.controller_epoch.get()
        {
            return Err(StoreError::invalid(
                "volume catalogue belongs to another worker session",
            ));
        }

        if let Some(previous) = head(&tx)? {
            for intent in previous.volumes {
                if !snapshot.volumes.iter().any(|next| {
                    protocol::same_allocation(&intent, next) && advances(&intent.state, &next.state)
                }) {
                    return Err(StoreError::invalid(
                        "volume catalogue loses or rewinds accepted storage identity",
                    ));
                }
            }
        }

        let mut seen = HashSet::new();
        for intent in &snapshot.volumes {
            intent.spec.validate()?;
            if intent.worker != Some(snapshot.node) || !seen.insert(intent.id) {
                return Err(StoreError::invalid(
                    "volume catalogue contains duplicate or foreign storage",
                ));
            }

            let existing: Option<Volume> = records::get(&tx, WORKER_VOLUME, [intent.id])?;
            let value = if let Some(mut value) = existing {
                if !protocol::same_allocation(intent, &value) {
                    return Err(StoreError::invalid("volume allocation changed"));
                }

                if intent.state == VolumeState::Deleting && value.state != VolumeState::Removed {
                    value.state = VolumeState::Deleting;
                }

                if !compatible(&intent.state, &value.state) {
                    return Err(StoreError::invalid(
                        "volume catalogue requires missing worker history",
                    ));
                }
                value
            } else {
                if !matches!(intent.state, VolumeState::Creating | VolumeState::Deleting) {
                    return Err(StoreError::invalid(
                        "existing volume has no worker provisioning history",
                    ));
                }
                intent.clone()
            };
            tx.execute(
                UPSERT_WORKER_VOLUME,
                params![value.id, records::encode(&value)?],
            )?;
        }

        tx.execute(
            "UPDATE volume_head SET record = ?1 WHERE id = 1",
            [records::encode(snapshot)?],
        )?;
        Ok(tx.commit()?)
    }

    pub(crate) fn volume_report(&self) -> Result<Report, StoreError> {
        Ok(Report {
            protocol: versions::CLUSTER_PROTOCOL,
            digest: head(&self.connection)?
                .map(|head| protocol::digest(&head))
                .transpose()?,
            volumes: worker_volumes(&self.connection)?,
        })
    }

    pub(crate) fn list_worker_volumes(&self) -> Result<Vec<Volume>, StoreError> {
        worker_volumes(&self.connection)
    }

    pub(crate) fn observe_worker_volume(
        &mut self,
        id: VolumeId,
        state: VolumeState,
    ) -> Result<bool, StoreError> {
        let tx = self.connection.write()?;
        let record: String = tx.query_row(WORKER_VOLUME, [id], |row| row.get(0))?;
        let mut value: Volume = records::decode(&record)?;
        if !matches!(
            (&value.state, &state),
            (
                VolumeState::Creating,
                VolumeState::Ready | VolumeState::Failed { .. }
            ) | (VolumeState::Deleting, VolumeState::Removed)
        ) {
            return Ok(false);
        }

        value.state = state;
        tx.execute(
            "UPDATE worker_volumes SET record = ?1 WHERE id = ?2",
            params![records::encode(&value)?, id],
        )?;
        tx.commit()?;
        Ok(true)
    }
}
