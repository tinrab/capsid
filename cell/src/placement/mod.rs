use std::collections::{BTreeMap, BTreeSet};

use rusqlite::Connection;

use crate::{
    cluster::{egress_authority, ingress, private_services},
    domain::{
        Instance, InstanceId, InstanceSpec, Isolation, NodeId, ObservedState, RequestId, Runtime,
        WorkloadId,
    },
    execution::ACTIVE_CAPACITY,
    image::ARCHITECTURE,
    node::{Capability, Ingress, Inspection, Scheduling},
    store::{self, StoreError, drain, failure, job_groups, workloads},
    volume::VolumeState,
    worker::admission::{Footprint, Reservations},
};

pub(crate) struct Candidate {
    pub node: NodeId,
    pub report: Inspection,
}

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
    let inputs = Inputs::gather(connection, spec, candidates, restarting)?;
    let request = Request {
        spec,
        workload,
        restarting,
    };
    score(&inputs, &request).map_err(|rejected| StoreError::Busy(Rejection::explain(&rejected)))
}

struct Request<'a> {
    spec: &'a InstanceSpec,
    workload: Option<WorkloadId>,
    restarting: Option<InstanceId>,
}

struct Node<'a> {
    candidate: &'a Candidate,
    unavailable: bool,
    reserved: Reservations,
}

struct Resident {
    instance: Instance,
    dormant: bool,
}

// Everything placement reads from the store, gathered before any scoring.
struct Inputs<'a> {
    storage_node: Option<NodeId>,
    nodes: Vec<Node<'a>>,
    residents: Vec<Resident>,
}

impl<'a> Inputs<'a> {
    fn gather(
        connection: &Connection,
        spec: &InstanceSpec,
        candidates: impl IntoIterator<Item = &'a Candidate>,
        restarting: Option<InstanceId>,
    ) -> Result<Self, StoreError> {
        let storage_node = storage_node(connection, spec)?;
        let nodes = candidates
            .into_iter()
            .map(|candidate| {
                let unavailable = failure::unavailable(connection, candidate.node)?.is_some()
                    || drain::draining(connection, candidate.node)?.is_some();
                let management =
                    store::management_reservations(connection, candidate.node, &candidate.report)?;
                let volumes = store::volumes::reservations(connection, candidate.node)?;
                Ok(Node {
                    candidate,
                    unavailable,
                    reserved: management + volumes,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        let mut statement = connection.prepare("SELECT record FROM instances")?;
        let residents = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
            .collect::<Result<Vec<_>, StoreError>>()?
            .into_iter()
            .filter(|instance| {
                instance.observed != ObservedState::Removed
                    && nodes
                        .iter()
                        .any(|node| instance.worker == Some(node.candidate.node))
            })
            .map(|instance| {
                let dormant =
                    Some(instance.id) != restarting && job_groups::dormant(connection, &instance)?;
                Ok(Resident { instance, dormant })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok(Self {
            storage_node,
            nodes,
            residents,
        })
    }
}

fn storage_node(
    connection: &Connection,
    spec: &InstanceSpec,
) -> Result<Option<NodeId>, StoreError> {
    let mut storage_node = None;
    for mount in &spec.mounts {
        let volume = store::find_volume(connection, &mount.volume.to_string())?;
        if volume.state != VolumeState::Ready {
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
    Ok(storage_node)
}

// Queued work explains whether it waits for capacity or for a capable worker.
fn score(inputs: &Inputs<'_>, request: &Request<'_>) -> Result<NodeId, BTreeSet<Rejection>> {
    let mut choices = Vec::new();
    let mut rejected = BTreeSet::new();
    for node in &inputs.nodes {
        match evaluate(inputs, node, request) {
            Ok(choice) => choices.push(choice),
            Err(rejection) => {
                rejected.insert(rejection);
            }
        }
    }

    choices.sort_unstable();
    choices.first().map(|(_, _, node)| *node).ok_or(rejected)
}

fn evaluate(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    request: &Request<'_>,
) -> Result<(usize, u64, NodeId), Rejection> {
    let report = &node.candidate.report;
    if node.unavailable {
        return Err(Rejection::Unavailable);
    }

    if let Some(storage) = inputs.storage_node
        && (storage != node.candidate.node || !report.has(Capability::RemoteVolumes))
    {
        return Err(Rejection::Storage);
    }

    let capabilities = report.scheduling.as_ref().ok_or(Rejection::Execution)?;
    let peer_memory = peer_memory(report)?;
    if let Some(missing) = missing_capability(report, capabilities, request.spec) {
        return Err(missing);
    }

    let (siblings, cpu) = load(inputs, node, capabilities, peer_memory, request)?;
    Ok((siblings, cpu, node.candidate.node))
}

fn peer_memory(report: &Inspection) -> Result<u64, Rejection> {
    match report.peer_network {
        Some(reservation) if reservation.validate(report.capacity.memory_total_mib) => {
            Ok(reservation.memory_mib)
        }
        Some(_) => Err(Rejection::Execution),
        None if matches!(report.ingress, Some(Ingress::Libp2p { .. })) => Err(Rejection::Execution),
        None => Ok(0),
    }
}

fn missing_capability(
    report: &Inspection,
    capabilities: &Scheduling,
    spec: &InstanceSpec,
) -> Option<Rejection> {
    let gvisor = spec.isolation == Isolation::Gvisor;
    if !report.has(Capability::Execution)
        || report.architecture != ARCHITECTURE
        || report.operating_system != "linux"
    {
        Some(Rejection::Execution)
    } else if !report.runtimes.contains(&spec.runtime) {
        Some(Rejection::Runtime)
    } else if (gvisor && !report.has(Capability::Gvisor))
        || (gvisor && spec.resources.gpus > 0 && !report.has(Capability::GvisorGpus))
        || (spec.runtime == Runtime::Docker && spec.isolation < report.minimum_isolation)
    {
        Some(Rejection::Isolation)
    } else if usize::from(spec.resources.gpus) > report.capacity.gpus {
        Some(Rejection::Gpus)
    } else if !spec.workspaces.is_empty() && !report.has(Capability::WorkspaceData) {
        Some(Rejection::Workspaces)
    } else if spec.private_network.is_some() && !private_services::capable(report) {
        Some(Rejection::PrivateNetwork)
    } else if spec.egress.policy().is_some() && !report.has(Capability::RestrictedEgress) {
        Some(Rejection::RestrictedEgress)
    } else if spec.egress.public() && !capabilities.public_egress {
        Some(Rejection::PublicEgress)
    } else if !spec.secret_environment.is_empty() && !report.has(Capability::SecretEnvironment) {
        Some(Rejection::SecretEnvironment)
    } else if !spec.published_ports.is_empty() && !ingress::capable(report) {
        Some(Rejection::Ingress)
    } else {
        None
    }
}

// Returns the node's sibling count and committed CPUs with this instance
// added, or a capacity rejection.
fn load(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    capabilities: &Scheduling,
    peer_memory: u64,
    request: &Request<'_>,
) -> Result<(usize, u64), Rejection> {
    let report = &node.candidate.report;
    let capacity = &report.capacity;
    let spec = request.spec;
    let memory = |instance: &InstanceSpec| {
        Footprint::from(instance)
            .memory_mib(capabilities.overhead_mib, capabilities.public_egress_mib)
    };
    let authority_memory = if report.has(Capability::RestrictedEgress) {
        egress_authority::MEMORY_MIB
    } else {
        0
    };
    let mut cpu = u64::from(spec.resources.vcpus);
    let mut gpus = usize::from(spec.resources.gpus);
    let mut ram = memory(spec)
        .saturating_add(authority_memory)
        .saturating_add(peer_memory)
        .saturating_add(node.reserved.memory_mib);
    let writable = if request.restarting.is_none() {
        u64::from(spec.resources.writable_mib) * 1024 * 1024
    } else {
        0
    };
    let mut disk = writable.saturating_add(node.reserved.disk_bytes);
    let mut active = 0;
    let mut siblings = 0;
    for resident in &inputs.residents {
        let instance = &resident.instance;
        if instance.worker != Some(node.candidate.node) {
            continue;
        }

        active += 1;
        siblings +=
            usize::from(request.workload.is_some() && instance.publisher == request.workload);
        if Some(instance.id) != request.restarting {
            gpus += usize::from(instance.spec.resources.gpus);
        }

        if Some(instance.id) != request.restarting && !resident.dormant {
            cpu = cpu.saturating_add(u64::from(instance.spec.resources.vcpus));
            ram = ram.saturating_add(memory(&instance.spec));
        }

        disk = disk.saturating_add(u64::from(instance.spec.resources.writable_mib) * 1024 * 1024);
    }

    // Available disk already excludes allocated backing. Charging complete
    // allocations again is conservative while reports contain no per-file usage.
    let reservations = Reservations {
        memory_mib: ram,
        disk_bytes: disk,
    };
    if active + i64::from(request.restarting.is_none()) > ACTIVE_CAPACITY
        || cpu > capacity.logical_cpus as u64
        || gpus > capacity.gpus
        || !reservations.fits_memory(capacity.memory_total_mib, 0)
        || !Reservations::default().fits_memory(capacity.memory_available_mib, memory(spec))
        || !reservations.fits_disk(capacity.storage_available_bytes, 0)
    {
        return Err(Rejection::Capacity);
    }
    Ok((siblings, cpu))
}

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
