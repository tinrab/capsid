pub mod node;
pub mod reservation;

use std::collections::BTreeSet;

use capsid_model::{
    Instance, InstanceId, InstanceSpec, Isolation, NodeId, Runtime, WorkloadId, cluster::Labels,
    execution::ACTIVE_CAPACITY,
};

use crate::{
    node::{Capability, Ingress, Report, Scheduling},
    reservation::{Footprint, Reservations},
};

pub struct Candidate {
    pub node: NodeId,
    pub report: Report,
}

pub struct Request<'a> {
    pub spec: &'a InstanceSpec,
    pub workload: Option<WorkloadId>,
    pub restarting: Option<InstanceId>,
}

pub struct Node<'a> {
    pub candidate: &'a Candidate,
    pub unavailable: bool,
    pub reserved: Reservations,
}

pub struct Resident {
    pub instance: Instance,
    pub dormant: bool,
}

// Everything placement reads from the store, gathered before any scoring.
pub struct Inputs<'a> {
    pub storage_node: Option<NodeId>,
    pub nodes: Vec<Node<'a>>,
    pub residents: Vec<Resident>,
}

#[derive(Debug)]
pub struct Rejected(BTreeSet<Rejection>);

// Queued work explains whether it waits for capacity or for a capable worker.
pub fn score(inputs: &Inputs<'_>, request: &Request<'_>) -> Result<NodeId, Rejected> {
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
    choices
        .first()
        .map(|(_, _, node)| *node)
        .ok_or(Rejected(rejected))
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

fn peer_memory(report: &Report) -> Result<u64, Rejection> {
    match report.peer_network {
        Some(reservation) if reservation.fits(report.capacity.memory_total_mib) => {
            Ok(reservation.memory_mib)
        }
        Some(_) => Err(Rejection::Execution),
        None if matches!(report.ingress, Some(Ingress::Libp2p { .. })) => Err(Rejection::Execution),
        None => Ok(0),
    }
}

fn missing_capability(
    report: &Report,
    capabilities: &Scheduling,
    spec: &InstanceSpec,
) -> Option<Rejection> {
    let gvisor = spec.isolation == Isolation::Gvisor;
    if !report.has(Capability::Execution) || !report.native_platform() {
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
    } else if spec.private_network.is_some() && !report.serves_private_networks() {
        Some(Rejection::PrivateNetwork)
    } else if spec.egress.policy().is_some() && !report.has(Capability::RestrictedEgress) {
        Some(Rejection::RestrictedEgress)
    } else if spec.egress.public() && !capabilities.public_egress {
        Some(Rejection::PublicEgress)
    } else if !spec.secret_environment.is_empty() && !report.has(Capability::SecretEnvironment) {
        Some(Rejection::SecretEnvironment)
    } else if !spec.published_ports.is_empty() && !report.serves_ingress() {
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
    let authority_memory = report.egress_authority_memory_mib();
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

impl Rejected {
    pub fn explain(&self) -> &'static str {
        match self.0.first() {
            None => "placement blocked: no online enrolled worker is available",
            Some(Rejection::Capacity) => {
                "placement blocked: compatible workers lack unreserved CPU, memory, or disk; waiting for capacity"
            }
            Some(Rejection::RestrictedEgress) => {
                "placement blocked: no online worker supports restricted egress through an authenticated network authority"
            }
            Some(Rejection::PublicEgress) => {
                "placement blocked: no online worker permits public egress"
            }
            Some(Rejection::PrivateNetwork) => {
                "placement blocked: no online worker supports private networks"
            }
            Some(Rejection::SecretEnvironment) => {
                "placement blocked: no online worker supports managed secret environment delivery"
            }
            Some(Rejection::Ingress) => {
                "placement blocked: no online worker supports published ports"
            }
            Some(Rejection::Workspaces) => {
                "placement blocked: no online worker supports workspace data"
            }
            Some(Rejection::Storage) => {
                "placement blocked: the worker owning the mounted volumes is not available for storage placement"
            }
            Some(Rejection::Execution) => {
                "placement blocked: no online worker advertises a compatible execution platform"
            }
            Some(Rejection::Runtime) => {
                "placement blocked: no online worker supports the instance's runtime"
            }
            Some(Rejection::Isolation) => {
                "placement blocked: no online worker provides the instance's isolation"
            }
            Some(Rejection::Gpus) => "placement blocked: no online worker has enough GPUs",
            Some(Rejection::Unavailable) => {
                "placement blocked: every matching worker is draining or unavailable"
            }
        }
    }
}

pub fn labels_match(required: &Labels, report: &Report) -> bool {
    report
        .scheduling
        .as_ref()
        .is_some_and(|capabilities| capabilities.labels.contains(required))
}
