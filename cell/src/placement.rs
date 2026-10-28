//! A placement decision and its resource reservation share the creation transaction.

use std::collections::BTreeMap;

use rusqlite::Connection;

use crate::{
    domain::{Instance, InstanceSpec, NodeId, ObservedState, RequestId},
    egress::EgressPolicy,
    node::Inspection,
    store::StoreError,
};

pub(crate) struct Candidate {
    pub node: NodeId,
    pub report: Inspection,
}

/// Reservations retain uncertain execution and all backing disks. Proven-terminal
/// group attempts release compute while retries wait for worker admission.
pub(crate) fn select(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: &[Candidate],
) -> Result<NodeId, StoreError> {
    select_for(
        connection,
        crate::store::workloads::publisher(connection, request)?,
        spec,
        candidates,
        None,
    )
}

/// Reacquire compute for a retained instance without allocating another disk or intent.
pub(crate) fn admit_restart(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<(), StoreError> {
    let candidates = candidates.iter().filter(|candidate| {
        Some(candidate.node) == instance.worker
            && candidate
                .report
                .scheduling
                .as_ref()
                .is_some_and(|capabilities| {
                    capabilities.jobs_version == Some(crate::job::REMOTE_VERSION)
                })
    });
    select_for(
        connection,
        instance.publisher,
        &instance.spec,
        candidates,
        Some(instance.id),
    )?;
    Ok(())
}

fn select_for<'a>(
    connection: &Connection,
    workload: Option<crate::domain::WorkloadId>,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<crate::domain::InstanceId>,
) -> Result<NodeId, StoreError> {
    let mut storage_node = None;
    for mount in &spec.mounts {
        let volume = crate::store::find_volume(connection, &mount.volume.to_string())?;
        if volume.state != crate::volume::VolumeState::Ready {
            return Err(StoreError::Conflict(
                "placement requires ready volume storage".into(),
            ));
        }
        let owner = volume.worker.ok_or_else(|| {
            StoreError::Conflict(
                "controller-local volumes cannot be placed on enrolled workers".into(),
            )
        })?;
        if storage_node.is_some_and(|node| node != owner) {
            return Err(StoreError::Conflict(
                "all mounted local volumes must belong to the same worker".into(),
            ));
        }
        storage_node = Some(owner);
    }
    let mut statement = connection.prepare("SELECT record FROM instances")?;
    let instances = statement
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>, StoreError>>()?;
    let mut choices = Vec::new();
    for candidate in candidates {
        if crate::store::failure::unavailable(connection, candidate.node)?.is_some() {
            continue;
        }
        if crate::store::drain::draining(connection, candidate.node)?.is_some() {
            continue;
        }
        if storage_node.is_some_and(|node| node != candidate.node) {
            continue;
        }
        if storage_node.is_some()
            && candidate.report.remote_volume_version != Some(crate::remote_volumes::VERSION)
        {
            continue;
        }
        let Some(capabilities) = &candidate.report.scheduling else {
            continue;
        };
        let capacity = &candidate.report.capacity;
        let peer_memory = match candidate.report.peer_network {
            Some(reservation) if reservation.validate(capacity.memory_total_mib) => {
                reservation.memory_mib
            }
            Some(_) => continue,
            None if matches!(
                candidate.report.ingress,
                Some(crate::node::Ingress::Libp2p { .. })
            ) =>
            {
                continue;
            }
            None => 0,
        };
        if capabilities.version != 1
            || !spec.workspaces.is_empty()
                && candidate.report.workspace_data_version != Some(crate::workspace::data::VERSION)
            || spec.private_network.is_some()
                && !crate::cluster::private_services::capable(&candidate.report)
            || candidate.report.execution_version != Some(crate::execution::VERSION)
            || !spec.secret_environment.is_empty()
                && candidate.report.secret_environment_version
                    != Some(crate::secrets::ENVIRONMENT_VERSION)
            || candidate.report.architecture != "x86_64"
            || candidate.report.runtime != "firecracker"
            || candidate.report.operating_system != "linux"
            || spec.egress == EgressPolicy::Public && !capabilities.public_egress
            || !spec.published_ports.is_empty()
                && !crate::cluster::ingress::capable(&candidate.report)
        {
            continue;
        }
        let memory = |instance: &InstanceSpec| {
            u64::from(instance.resources.memory_mib)
                .saturating_add(capabilities.overhead_mib)
                .saturating_add(crate::private_network::gateway_memory_mib(
                    instance.private_network.is_some(),
                ))
                .saturating_add(
                    if instance.egress == EgressPolicy::Public || instance.private_network.is_some()
                    {
                        capabilities.public_egress_mib
                    } else {
                        0
                    },
                )
        };
        let management =
            crate::store::management_reservations(connection, candidate.node, &candidate.report)?;
        let volumes = crate::store::volumes::reservations(connection, candidate.node)?;
        let mut cpu = u64::from(spec.resources.vcpus);
        let mut ram = memory(spec)
            .saturating_add(peer_memory)
            .saturating_add(management.0)
            .saturating_add(volumes.0);
        let mut disk = (if restarting.is_none() {
            u64::from(spec.resources.writable_mib) * 1024 * 1024
        } else {
            0
        })
        .saturating_add(management.1)
        .saturating_add(volumes.1);
        let mut active = 0;
        let mut siblings = 0;
        for instance in &instances {
            if instance.worker != Some(candidate.node)
                || instance.observed == ObservedState::Removed
            {
                continue;
            }
            active += 1;
            siblings += usize::from(workload.is_some() && instance.publisher == workload);
            if Some(instance.id) != restarting
                && !crate::store::job_groups::dormant(connection, instance)?
            {
                cpu = cpu.saturating_add(u64::from(instance.spec.resources.vcpus));
                ram = ram.saturating_add(memory(&instance.spec));
            }
            disk =
                disk.saturating_add(u64::from(instance.spec.resources.writable_mib) * 1024 * 1024);
        }
        // Available disk already excludes allocated backing. Charging complete
        // allocations again is conservative while reports contain no per-file usage.
        let reservations = crate::admission::Reservations {
            memory_mib: ram,
            disk_bytes: disk,
        };
        if active + i64::from(restarting.is_none()) > crate::execution::ACTIVE_CAPACITY
            || cpu > capacity.logical_cpus as u64
            || !reservations.fits_memory(capacity.memory_total_mib, 0)
            || !crate::admission::Reservations::default()
                .fits_memory(capacity.memory_available_mib, memory(spec))
            || !reservations.fits_disk(capacity.storage_available_bytes, 0)
        {
            continue;
        }
        choices.push((siblings, cpu, candidate.node));
    }
    choices.sort_unstable();
    choices.first().map(|(_, _, node)| *node).ok_or(StoreError::Busy(
        "placement blocked: no matching online execution-capable worker has unreserved CPU, memory, and disk capacity",
    ))
}

pub(crate) fn labels_match(required: &BTreeMap<String, String>, report: &Inspection) -> bool {
    report.scheduling.as_ref().is_some_and(|capabilities| {
        required
            .iter()
            .all(|(key, value)| capabilities.labels.get(key) == Some(value))
    })
}

#[cfg(test)]
mod tests;
