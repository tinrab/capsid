use std::collections::HashSet;

use rusqlite::Connection;

use super::{ControllerStore, StoreError, records};
use crate::{
    domain::{ClusterId, NodeId, ObservedState},
    node::Inspection,
    remote_volumes::{self as protocol, Report, Snapshot},
    store::worker::volumes::compatible,
    versions,
    volume::Volume,
};

const PENDING_ON_WORKER: &str = "
    SELECT COUNT(*) FROM volumes
    WHERE json_extract(record, '$.worker') = ?1
        AND json_extract(record, '$.state.kind') IN ('creating', 'deleting')";

const PENDING_RECORDS_ON_WORKER: &str = "
    SELECT record FROM volumes
    WHERE json_extract(record, '$.worker') = ?1
        AND json_extract(record, '$.state.kind') IN ('creating', 'deleting')";

impl ControllerStore {
    pub(crate) fn admit_remote_volume(
        &self,
        node: NodeId,
        report: &Inspection,
        size_mib: u64,
    ) -> Result<(), StoreError> {
        records::ensure_capacity(
            &self.connection,
            PENDING_ON_WORKER,
            [node],
            crate::volume::MAX_PROVISIONING_JOBS as u64,
            StoreError::Busy("owning worker volume provisioning or deletion capacity is busy"),
        )?;

        let mut resources = reservations(&self.connection, node)?;
        let management = super::management_reservations(&self.connection, node, report)?;
        resources.0 = resources.0.saturating_add(management.0);
        resources.1 = resources.1.saturating_add(management.1);
        let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
        for instance in self
            .list_instances()?
            .into_iter()
            .filter(|i| i.worker == Some(node) && i.observed != ObservedState::Removed)
        {
            resources.0 = resources.0.saturating_add(
                u64::from(instance.spec.resources.memory_mib)
                    + overhead
                    + if instance.spec.egress.public() {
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
        let volumes = records::list(
            &self.connection,
            "SELECT record FROM volumes WHERE json_extract(record, '$.worker') = ?1 ORDER BY id",
            [node],
        )?;
        let snapshot = Snapshot {
            protocol: versions::CLUSTER,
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
        if report.protocol != versions::CLUSTER || report.volumes.len() > protocol::CAPACITY {
            return Err(StoreError::invalid("invalid worker volume report"));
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

        let mut seen = HashSet::new();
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
    let mut memory = 0_u64;
    let mut disk = 0_u64;
    for volume in records::list::<Volume>(connection, PENDING_RECORDS_ON_WORKER, [node])? {
        memory = memory.saturating_add(crate::volume_jobs::RESERVATION_MIB);
        disk = disk.saturating_add(volume.spec.size_mib.saturating_mul(1024 * 1024));
    }
    Ok((memory, disk))
}

#[cfg(test)]
mod tests;
