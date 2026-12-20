use std::collections::HashSet;

use capsid_core::{len_u64, units::mib};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ClusterId, NodeId, ObservedState, ProjectId, versions,
    volume::{
        MAX_PROVISIONING_JOBS, Spec,
        remote::{self as protocol, Snapshot},
    },
};
use capsid_placement::{
    Candidate,
    node::Report,
    reservation::{Reservations, VOLUME_PROVISIONING_MEMORY_MIB},
};
use capsid_worker_journal::compatible;

use crate::controller::{
    ControllerStore, management, placement, projects::policy, volumes::reservations,
};

const PENDING_ON_WORKER: &str = "
    SELECT COUNT(*) FROM volumes WHERE worker = ?1 AND state IN ('creating', 'deleting')";

const ON_WORKER: &str = "SELECT record FROM volumes WHERE worker = ?1 ORDER BY id";

impl ControllerStore {
    // The worker for a new volume that names none: of those the project may
    // use that store volumes of its runtime and have room, the one left with
    // the most free disk.
    pub fn place_volume(
        &self,
        project: ProjectId,
        spec: &Spec,
        candidates: &[Candidate],
        except: Option<NodeId>,
    ) -> Result<NodeId> {
        let mut best = None;
        let mut refused = None;
        for candidate in policy::placement(&self.connection, project, candidates, None)? {
            let node = candidate.node;
            if Some(node) == except
                || !candidate.report.stores(spec.runtime)
                || placement::admit_node(&self.connection, node).is_err()
            {
                continue;
            }

            match self.admit_volume(node, &candidate.report, spec.size_mib) {
                Ok(free) => best = best.max(Some((free, node))),
                Err(error) if error.is_temporary_refusal() => refused = Some(error),
                Err(error) => return Err(error),
            }
        }

        match (best, refused) {
            (Some((_, node)), _) => Ok(node),
            (None, Some(error)) => Err(error),
            (None, None) => Err(StoreError::busy(
                "no worker that may hold the volume is online",
            )),
        }
    }

    // The disk the worker has left once it holds the volume.
    pub fn admit_volume(&self, node: NodeId, report: &Report, size_mib: u64) -> Result<u64> {
        let tx = self.connection.snapshot()?;
        records::ensure_capacity(
            &tx,
            PENDING_ON_WORKER,
            [node],
            MAX_PROVISIONING_JOBS,
            || StoreError::busy("owning worker volume provisioning or deletion capacity is busy"),
        )?;

        let mut resources = reservations(&tx, node)?;
        let management = management::reservations(&tx, node, report)?;
        resources.memory_mib = resources.memory_mib.saturating_add(management.memory_mib);
        resources.disk_bytes = resources.disk_bytes.saturating_add(management.disk_bytes);
        let overhead = report.scheduling.as_ref().map_or(128, |s| s.overhead_mib);
        for instance in self
            .all_instances()?
            .into_iter()
            .filter(|i| i.worker == node && i.observed != ObservedState::Removed)
        {
            if !placement::ended(&tx, &instance)? {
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
            }

            resources.disk_bytes = resources
                .disk_bytes
                .saturating_add(mib(u64::from(instance.spec.resources.writable_mib)));
        }

        let reserved = resources;
        let needed = VOLUME_PROVISIONING_MEMORY_MIB;
        if !reserved.fits_memory(report.capacity.memory_total_mib, needed)
            || !Reservations::default().fits_memory(report.capacity.memory_available_mib, needed)
            || !reserved.fits_disk(report.capacity.storage_available_bytes, mib(size_mib))
        {
            return Err(StoreError::busy(
                "owning worker has insufficient unreserved volume capacity",
            ));
        }
        Ok(report
            .capacity
            .storage_available_bytes
            .saturating_sub(reserved.disk_bytes)
            .saturating_sub(mib(size_mib)))
    }

    pub fn volume_snapshot(&self, cluster: ClusterId, node: NodeId) -> Result<Snapshot> {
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

    pub fn observe_volumes(
        &mut self,
        snapshot: &Snapshot,
        report: &protocol::Report,
    ) -> Result<()> {
        if report.protocol != versions::CLUSTER_PROTOCOL
            || len_u64(report.volumes.len()) > protocol::CAPACITY
        {
            return Err(StoreError::invalid("invalid worker volume report"));
        }

        // A reply lost before a new snapshot was installed is harmless. The next
        // response resends current intent; no old facts may overwrite it.
        if report.digest.as_deref() != Some(protocol::digest(snapshot)?.as_str()) {
            return Ok(());
        }

        if report.volumes.len() != snapshot.volumes.len() {
            return Err(StoreError::conflict("worker volume report is incomplete"));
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
