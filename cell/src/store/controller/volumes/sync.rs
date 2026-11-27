use std::collections::HashSet;

use cell_model::{ClusterId, NodeId, ObservedState};

use super::{ControllerStore, StoreError, management_reservations, records, reservations};
use crate::{
    node::Report,
    store::worker::volumes::compatible,
    versions,
    volume::{
        MAX_PROVISIONING_JOBS,
        remote::{self as protocol, Snapshot},
    },
    worker::admission::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB},
};

const PENDING_ON_WORKER: &str = "
    SELECT COUNT(*) FROM volumes WHERE worker = ?1 AND state IN ('creating', 'deleting')";

const ON_WORKER: &str = "SELECT record FROM volumes WHERE worker = ?1 ORDER BY id";

impl ControllerStore {
    pub(crate) fn admit_remote_volume(
        &self,
        node: NodeId,
        report: &Report,
        size_mib: u64,
    ) -> Result<(), StoreError> {
        records::ensure_capacity(
            &self.connection,
            PENDING_ON_WORKER,
            [node],
            MAX_PROVISIONING_JOBS as u64,
            StoreError::busy("owning worker volume provisioning or deletion capacity is busy"),
        )?;

        let mut resources = reservations(&self.connection, node)?;
        let management = management_reservations(&self.connection, node, report)?;
        resources.memory_mib = resources.memory_mib.saturating_add(management.memory_mib);
        resources.disk_bytes = resources.disk_bytes.saturating_add(management.disk_bytes);
        let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
        for instance in self
            .list_instances()?
            .into_iter()
            .filter(|i| i.worker == Some(node) && i.observed != ObservedState::Removed)
        {
            resources.memory_mib = resources.memory_mib.saturating_add(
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
            resources.disk_bytes = resources
                .disk_bytes
                .saturating_add(u64::from(instance.spec.resources.writable_mib) * 1024 * 1024);
        }

        let reserved = resources;
        let needed = VOLUME_PROVISIONING_MEMORY_MIB;
        if !reserved.fits_memory(report.capacity.memory_total_mib, needed)
            || !Reservations::default().fits_memory(report.capacity.memory_available_mib, needed)
            || !reserved.fits_disk(
                report.capacity.storage_available_bytes,
                size_mib.saturating_mul(1024 * 1024),
            )
        {
            return Err(StoreError::busy(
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
        let volumes = records::list(&self.connection, ON_WORKER, [node])?;
        let snapshot = Snapshot {
            protocol: versions::CLUSTER_PROTOCOL,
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
        report: &protocol::Report,
    ) -> Result<(), StoreError> {
        if report.protocol != versions::CLUSTER_PROTOCOL
            || report.volumes.len() > protocol::CAPACITY
        {
            return Err(StoreError::invalid("invalid worker volume report"));
        }

        // A reply lost before a new snapshot was installed is harmless. The next
        // response resends current intent; no old facts may overwrite it.
        if report.digest.as_deref() != Some(protocol::digest(snapshot)?.as_str()) {
            return Ok(());
        }

        if report.volumes.len() != snapshot.volumes.len() {
            return Err(StoreError::conflict(
                "worker volume report is incomplete",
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
                return Err(StoreError::conflict(
                    "worker volume report differs from accepted allocation",
                ));
            }
        }

        for volume in &report.volumes {
            self.observe_volume(volume.id, volume.state.clone())?;
        }
        Ok(())
    }
}
