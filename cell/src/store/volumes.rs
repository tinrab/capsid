//! Durable enrolled-worker volume catalogue and controller observations.

use super::{ControllerStore, StoreError, WorkerJournal, agent, node};
use crate::{
    domain::{ClusterId, NodeId, VolumeId},
    remote_volumes::{self as protocol, Report, Snapshot},
    volume::{Volume, VolumeState},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use std::io;

#[cfg(test)]
mod tests;

fn error(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

pub(super) fn check(connection: &Connection) -> Result<(), StoreError> {
    let transaction = connection.unchecked_transaction()?;
    check_inner(&transaction)?;
    transaction.commit()?;
    Ok(())
}

fn check_inner(connection: &Connection) -> Result<(), StoreError> {
    let version: u32 = connection.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let count: i64 = connection.query_row("SELECT count(*) FROM sqlite_schema WHERE type='table' AND name IN ('volume_head','worker_volumes')", [], |r|r.get(0))?;
    if count == 0 && version < 21 {
        return Ok(());
    }
    if count != 2 {
        return Err(StoreError::Conflict(
            "worker volume catalogue is missing".into(),
        ));
    }
    let head: Option<String> =
        connection.query_row("SELECT record FROM volume_head WHERE id=1", [], |r| {
            r.get(0)
        })?;
    let rows = records(connection)?;
    if let Some(head) = head {
        let snapshot: Snapshot = serde_json::from_str(&head)?;
        protocol::digest(&snapshot)?;
        if node::read_identity(connection)? != Some(snapshot.node)
            || node::read_cluster(connection)?.map(|c| c.0) != Some(snapshot.cluster)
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

pub(super) fn validate_mounts(
    connection: &Connection,
    instance: &crate::domain::Instance,
    node: NodeId,
) -> io::Result<()> {
    if instance.desired != crate::domain::DesiredState::Running || instance.spec.mounts.is_empty() {
        return Ok(());
    }
    let volumes = records(connection).map_err(io::Error::other)?;
    for mount in &instance.spec.mounts {
        if !volumes.iter().any(|v| {
            v.id == mount.volume && v.worker == Some(node) && v.state == VolumeState::Ready
        }) {
            return Err(error(
                "application mount requires ready storage accepted on this worker",
            ));
        }
    }
    Ok(())
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS volume_head(id INTEGER PRIMARY KEY CHECK(id=1),record TEXT);
        INSERT OR IGNORE INTO volume_head VALUES(1,NULL);
        CREATE TABLE IF NOT EXISTS worker_volumes(id TEXT PRIMARY KEY,record TEXT NOT NULL);",
    )?;
    Ok(())
}

fn records(connection: &Connection) -> Result<Vec<Volume>, StoreError> {
    let mut statement = connection.prepare("SELECT record FROM worker_volumes ORDER BY id")?;
    statement
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}

fn compatible(desired: &VolumeState, actual: &VolumeState) -> bool {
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

impl ControllerStore {
    pub(crate) fn admit_remote_volume(
        &self,
        node: NodeId,
        report: &crate::node::Inspection,
        size_mib: u64,
    ) -> Result<(), StoreError> {
        let pending: i64 = self.connection.query_row("SELECT count(*) FROM volumes WHERE json_extract(record,'$.worker')=?1 AND json_extract(record,'$.state.kind') IN ('creating','deleting')",[node.to_string()],|r|r.get(0))?;
        if pending >= crate::volume::MAX_PROVISIONING_JOBS as i64 {
            return Err(StoreError::Busy(
                "owning worker volume provisioning or deletion capacity is busy",
            ));
        }
        let mut resources = reservations(&self.connection, node)?;
        let management = super::management_reservations(&self.connection, node, report)?;
        resources.0 = resources.0.saturating_add(management.0);
        resources.1 = resources.1.saturating_add(management.1);
        let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
        for instance in self.list()?.into_iter().filter(|i| {
            i.worker == Some(node) && i.observed != crate::domain::ObservedState::Removed
        }) {
            resources.0 = resources.0.saturating_add(
                u64::from(instance.spec.resources.memory_mib)
                    + overhead
                    + if instance.spec.egress == crate::egress::EgressPolicy::Public {
                        report
                            .scheduling
                            .as_ref()
                            .map_or(128, |s| s.public_egress_mib)
                    } else {
                        0
                    },
            );
            resources.1 = resources
                .1
                .saturating_add(u64::from(instance.spec.resources.writable_mib) * 1024 * 1024);
        }
        let reserved = crate::admission::Reservations {
            memory_mib: resources.0,
            disk_bytes: resources.1,
        };
        let needed = crate::volume_jobs::RESERVATION_MIB;
        if !reserved.fits_memory(report.capacity.memory_total_mib, needed)
            || !crate::admission::Reservations::default()
                .fits_memory(report.capacity.memory_available_mib, needed)
            || !reserved.fits_disk(
                report.capacity.storage_available_bytes,
                size_mib.saturating_mul(1024 * 1024),
            )
        {
            return Err(StoreError::Busy(
                "owning worker has insufficient unreserved volume capacity",
            ));
        }
        Ok(())
    }
    pub(crate) fn volume_snapshot(
        &self,
        cluster: ClusterId,
        node: NodeId,
    ) -> Result<Snapshot, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT record FROM volumes WHERE json_extract(record,'$.worker')=?1 ORDER BY id",
        )?;
        let volumes = statement
            .query_map([node.to_string()], |r| r.get::<_, String>(0))?
            .map(|r| Ok(serde_json::from_str(&r?)?))
            .collect::<Result<Vec<Volume>, StoreError>>()?;
        let snapshot = Snapshot {
            protocol: protocol::VERSION,
            cluster,
            node,
            volumes,
        };
        protocol::digest(&snapshot)?;
        Ok(snapshot)
    }

    pub(crate) fn observe_volumes(
        &mut self,
        snapshot: &Snapshot,
        report: &Report,
    ) -> Result<(), StoreError> {
        if report.protocol != protocol::VERSION || report.volumes.len() > protocol::CAPACITY {
            return Err(StoreError::Conflict("invalid worker volume report".into()));
        }
        // A reply lost before a new snapshot was installed is harmless. The next
        // response resends current intent; no old facts may overwrite it.
        if report.digest.as_deref() != Some(protocol::digest(snapshot)?.as_str()) {
            return Ok(());
        }
        if report.volumes.len() != snapshot.volumes.len() {
            return Err(StoreError::Conflict(
                "worker volume report is incomplete".into(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for volume in &report.volumes {
            if !protocol::bounded_state(volume)
                || !seen.insert(volume.id)
                || !snapshot.volumes.iter().any(|intent| {
                    protocol::same_allocation(intent, volume)
                        && compatible(&intent.state, &volume.state)
                })
            {
                return Err(StoreError::Conflict(
                    "worker volume report differs from accepted allocation".into(),
                ));
            }
        }
        for volume in &report.volumes {
            self.observe_volume(volume.id, volume.state.clone())?;
        }
        Ok(())
    }
}

pub(crate) fn reservations(
    connection: &Connection,
    node: NodeId,
) -> Result<(u64, u64), StoreError> {
    let mut statement = connection.prepare("SELECT record FROM volumes WHERE json_extract(record,'$.worker')=?1 AND json_extract(record,'$.state.kind') IN ('creating','deleting')")?;
    let mut memory = 0_u64;
    let mut disk = 0_u64;
    for row in statement.query_map([node.to_string()], |r| r.get::<_, String>(0))? {
        let volume: Volume = serde_json::from_str(&row?)?;
        memory = memory.saturating_add(crate::volume_jobs::RESERVATION_MIB);
        disk = disk.saturating_add(volume.spec.size_mib.saturating_mul(1024 * 1024));
    }
    Ok((memory, disk))
}

impl WorkerJournal {
    pub(crate) fn accept_volumes(
        &mut self,
        session: crate::cluster::sessions::Session,
        snapshot: &Snapshot,
    ) -> io::Result<()> {
        protocol::digest(snapshot)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let cluster = node::read_cluster(&tx).map_err(io::Error::other)?;
        let (agent, epoch) = agent::read(&tx).map_err(io::Error::other)?;
        if cluster.map(|c| c.0) != Some(snapshot.cluster)
            || snapshot.node != session.node
            || node::read_identity(&tx).map_err(io::Error::other)? != Some(session.node)
            || agent != Some(session.agent)
            || epoch != session.controller_epoch.get()
        {
            return Err(error("volume catalogue belongs to another worker session"));
        }
        let old: Option<String> = tx
            .query_row("SELECT record FROM volume_head WHERE id=1", [], |r| {
                r.get(0)
            })
            .map_err(io::Error::other)?;
        if let Some(old) = old {
            let previous: Snapshot = serde_json::from_str(&old)?;
            for intent in previous.volumes {
                if !snapshot.volumes.iter().any(|next| {
                    protocol::same_allocation(&intent, next) && advances(&intent.state, &next.state)
                }) {
                    return Err(error(
                        "volume catalogue loses or rewinds accepted storage identity",
                    ));
                }
            }
        }
        let mut seen = std::collections::HashSet::new();
        for intent in &snapshot.volumes {
            intent.spec.validate()?;
            if intent.worker != Some(snapshot.node) || !seen.insert(intent.id) {
                return Err(error(
                    "volume catalogue contains duplicate or foreign storage",
                ));
            }
            let existing: Option<String> = tx
                .query_row(
                    "SELECT record FROM worker_volumes WHERE id=?1",
                    [intent.id.to_string()],
                    |r| r.get(0),
                )
                .optional()
                .map_err(io::Error::other)?;
            let value = if let Some(existing) = existing {
                let mut value: Volume = serde_json::from_str(&existing)?;
                if !protocol::same_allocation(intent, &value) {
                    return Err(error("volume allocation changed"));
                }
                if intent.state == VolumeState::Deleting && value.state != VolumeState::Removed {
                    value.state = VolumeState::Deleting;
                }
                if !compatible(&intent.state, &value.state) {
                    return Err(error("volume catalogue requires missing worker history"));
                }
                value
            } else {
                if !matches!(intent.state, VolumeState::Creating | VolumeState::Deleting) {
                    return Err(error("existing volume has no worker provisioning history"));
                }
                intent.clone()
            };
            tx.execute("INSERT INTO worker_volumes VALUES(?1,?2) ON CONFLICT(id) DO UPDATE SET record=excluded.record", params![value.id.to_string(),serde_json::to_string(&value)?]).map_err(io::Error::other)?;
        }
        tx.execute(
            "UPDATE volume_head SET record=?1 WHERE id=1",
            [serde_json::to_string(snapshot)?],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)
    }

    pub(crate) fn volume_report(&self) -> io::Result<Report> {
        let head: Option<String> = self
            .connection
            .query_row("SELECT record FROM volume_head WHERE id=1", [], |r| {
                r.get(0)
            })
            .map_err(io::Error::other)?;
        Ok(Report {
            protocol: protocol::VERSION,
            digest: head
                .map(|h| protocol::digest(&serde_json::from_str(&h)?))
                .transpose()?,
            volumes: records(&self.connection).map_err(io::Error::other)?,
        })
    }

    pub(crate) fn worker_volumes(&self) -> io::Result<Vec<Volume>> {
        records(&self.connection).map_err(io::Error::other)
    }

    pub(crate) fn observe_worker_volume(
        &mut self,
        id: VolumeId,
        state: VolumeState,
    ) -> io::Result<bool> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(io::Error::other)?;
        let record: String = tx
            .query_row(
                "SELECT record FROM worker_volumes WHERE id=?1",
                [id.to_string()],
                |r| r.get(0),
            )
            .map_err(io::Error::other)?;
        let mut value: Volume = serde_json::from_str(&record)?;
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
            "UPDATE worker_volumes SET record=?1 WHERE id=?2",
            params![serde_json::to_string(&value)?, id.to_string()],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(true)
    }
}
