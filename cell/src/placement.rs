//! A placement decision and its resource reservation share the creation transaction.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;

use crate::{
    domain::{
        Instance, InstanceId, InstanceSpec, Isolation, NodeId, ObservedState, RequestId, Runtime,
        WorkloadId,
    },
    execution::ACTIVE_CAPACITY,
    node::{Capability, Inspection},
    store::{StoreError, drain, failure, job_groups, workloads},
};

pub(crate) struct Candidate {
    pub node: NodeId,
    pub report: Inspection,
}

/// Reservations retain uncertain execution and all backing disks. Proven-terminal
/// group attempts release compute while retries wait for worker admission.
pub(crate) fn select<'a>(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId, StoreError> {
    select_for(
        connection,
        workloads::publisher(connection, request)?,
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
    let candidates = candidates
        .iter()
        .filter(|candidate| Some(candidate.node) == instance.worker);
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
    workload: Option<WorkloadId>,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    restarting: Option<InstanceId>,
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
    // Queued work explains whether it waits for capacity or for a capable worker.
    let mut rejected = BTreeSet::new();
    for candidate in candidates {
        if failure::unavailable(connection, candidate.node)?.is_some()
            || drain::draining(connection, candidate.node)?.is_some()
        {
            rejected.insert(Rejection::Unavailable);
            continue;
        }
        if storage_node.is_some_and(|node| node != candidate.node) {
            rejected.insert(Rejection::Storage);
            continue;
        }
        if storage_node.is_some() && !candidate.report.has(Capability::RemoteVolumes) {
            rejected.insert(Rejection::Storage);
            continue;
        }
        let Some(capabilities) = &candidate.report.scheduling else {
            rejected.insert(Rejection::Execution);
            continue;
        };
        let capacity = &candidate.report.capacity;
        let peer_memory = match candidate.report.peer_network {
            Some(reservation) if reservation.validate(capacity.memory_total_mib) => {
                reservation.memory_mib
            }
            Some(_) => {
                rejected.insert(Rejection::Execution);
                continue;
            }
            None if matches!(
                candidate.report.ingress,
                Some(crate::node::Ingress::Libp2p { .. })
            ) =>
            {
                rejected.insert(Rejection::Execution);
                continue;
            }
            None => 0,
        };
        let missing = if !candidate.report.has(Capability::Execution)
            || candidate.report.architecture != cell_image::ARCHITECTURE
            || candidate.report.operating_system != "linux"
        {
            Some(Rejection::Execution)
        } else if !candidate.report.runtimes.contains(&spec.runtime) {
            Some(Rejection::Runtime)
        } else if (spec.isolation == Isolation::Gvisor && !candidate.report.has(Capability::Gvisor))
            || (spec.isolation == Isolation::Gvisor
                && spec.resources.gpus > 0
                && !candidate.report.has(Capability::GvisorGpus))
            || (spec.runtime == Runtime::Docker
                && spec.isolation < candidate.report.minimum_isolation)
        {
            Some(Rejection::Isolation)
        } else if usize::from(spec.resources.gpus) > candidate.report.capacity.gpus {
            Some(Rejection::Gpus)
        } else if !spec.workspaces.is_empty() && !candidate.report.has(Capability::WorkspaceData) {
            Some(Rejection::Workspaces)
        } else if spec.private_network.is_some()
            && !crate::cluster::private_services::capable(&candidate.report)
        {
            Some(Rejection::PrivateNetwork)
        } else if spec.egress.policy().is_some()
            && !candidate.report.has(Capability::RestrictedEgress)
        {
            Some(Rejection::RestrictedEgress)
        } else if spec.egress.public() && !capabilities.public_egress {
            Some(Rejection::PublicEgress)
        } else if !spec.secret_environment.is_empty()
            && !candidate.report.has(Capability::SecretEnvironment)
        {
            Some(Rejection::SecretEnvironment)
        } else if !spec.published_ports.is_empty()
            && !crate::cluster::ingress::capable(&candidate.report)
        {
            Some(Rejection::Ingress)
        } else {
            None
        };
        if let Some(missing) = missing {
            rejected.insert(missing);
            continue;
        }
        let memory = |instance: &InstanceSpec| {
            crate::domain::execution_memory_mib(
                &instance.resources,
                instance.egress,
                instance.private_network.is_some(),
                capabilities.overhead_mib,
                capabilities.public_egress_mib,
            )
        };
        let management =
            crate::store::management_reservations(connection, candidate.node, &candidate.report)?;
        let volumes = crate::store::volumes::reservations(connection, candidate.node)?;
        let mut cpu = u64::from(spec.resources.vcpus);
        let mut gpus = usize::from(spec.resources.gpus);
        let mut ram = memory(spec)
            .saturating_add(if candidate.report.has(Capability::RestrictedEgress) {
                crate::cluster::egress::MEMORY_MIB
            } else {
                0
            })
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
            if Some(instance.id) != restarting {
                gpus += usize::from(instance.spec.resources.gpus);
            }
            if Some(instance.id) != restarting && !job_groups::dormant(connection, instance)? {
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
        if active + i64::from(restarting.is_none()) > ACTIVE_CAPACITY
            || cpu > capacity.logical_cpus as u64
            || gpus > capacity.gpus
            || !reservations.fits_memory(capacity.memory_total_mib, 0)
            || !crate::admission::Reservations::default()
                .fits_memory(capacity.memory_available_mib, memory(spec))
            || !reservations.fits_disk(capacity.storage_available_bytes, 0)
        {
            rejected.insert(Rejection::Capacity);
            continue;
        }
        choices.push((siblings, cpu, candidate.node));
    }
    choices.sort_unstable();
    choices
        .first()
        .map(|(_, _, node)| *node)
        .ok_or_else(|| StoreError::Busy(Rejection::explain(&rejected)))
}

/// Why one candidate cannot run a specification. Ordered from most to least actionable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rejection {
    Capacity,
    RestrictedEgress,
    PublicEgress,
    PrivateNetwork,
    SecretEnvironment,
    Ingress,
    Workspaces,
    Storage,
    Execution,
    Runtime,
    Isolation,
    Gpus,
    Unavailable,
}

impl Rejection {
    /// A capable but full worker means waiting; otherwise name the missing capability.
    fn explain(rejected: &BTreeSet<Self>) -> &'static str {
        match rejected.first() {
            None => "placement blocked: no online enrolled worker is available",
            Some(Self::Capacity) => {
                "placement blocked: compatible workers lack unreserved CPU, memory, or disk; waiting for capacity"
            }
            Some(Self::RestrictedEgress) => {
                "placement blocked: no online worker supports restricted egress through an authenticated network authority"
            }
            Some(Self::PublicEgress) => "placement blocked: no online worker permits public egress",
            Some(Self::PrivateNetwork) => {
                "placement blocked: no online worker supports private networks"
            }
            Some(Self::SecretEnvironment) => {
                "placement blocked: no online worker supports managed secret environment delivery"
            }
            Some(Self::Ingress) => "placement blocked: no online worker supports published ports",
            Some(Self::Workspaces) => "placement blocked: no online worker supports workspace data",
            Some(Self::Storage) => {
                "placement blocked: the worker owning the mounted volumes is not available for storage placement"
            }
            Some(Self::Execution) => {
                "placement blocked: no online worker advertises a compatible execution platform"
            }
            Some(Self::Runtime) => {
                "placement blocked: no online worker supports the instance's runtime"
            }
            Some(Self::Isolation) => {
                "placement blocked: no online worker provides the instance's isolation"
            }
            Some(Self::Gpus) => "placement blocked: no online worker has enough GPUs",
            Some(Self::Unavailable) => {
                "placement blocked: every matching worker is draining or unavailable"
            }
        }
    }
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
