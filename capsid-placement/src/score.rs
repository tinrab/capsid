use capsid_model::{
    EgressPolicy, InstanceId, InstanceSpec, Isolation, Launch, NodeId, Resources, Runtime,
    WorkloadId,
    cluster::Labels,
    execution::ACTIVE_CAPACITY,
    mib,
    placement::{Refusal, Rejection, Resource, WorkerRejection},
};

use crate::{
    node::{Capability, Ingress, Report, Scheduling},
    reservation::{Footprint, Reservations},
};

pub struct Candidate {
    pub node: NodeId,
    pub report: Report,
}

// What placement reads of an instance: a resolved spec, or the launch of a
// revision whose image a plan has not resolved.
#[derive(Debug, Clone)]
pub struct Demand {
    pub resources: Resources,
    pub egress: EgressPolicy,
    pub private_network: bool,
    pub runtime: Runtime,
    pub isolation: Isolation,
    pub workspaces: bool,
    pub published_ports: bool,
}

impl From<&InstanceSpec> for Demand {
    fn from(spec: &InstanceSpec) -> Self {
        Self {
            resources: spec.resources.clone(),
            egress: spec.egress,
            private_network: spec.private_network.is_some(),
            runtime: spec.runtime,
            isolation: spec.isolation,
            workspaces: !spec.workspaces.is_empty(),
            published_ports: !spec.published_ports.is_empty(),
        }
    }
}

impl From<&Launch> for Demand {
    fn from(launch: &Launch) -> Self {
        Self {
            resources: launch.resources.clone(),
            egress: launch.egress,
            private_network: launch.private_network.is_some(),
            runtime: launch.runtime,
            isolation: launch.isolation,
            workspaces: !launch.workspaces.is_empty(),
            published_ports: !launch.published_ports.is_empty(),
        }
    }
}

impl Demand {
    fn memory_mib(&self, supervisor_mib: u64, network_mib: u64) -> u64 {
        Footprint {
            resources: &self.resources,
            egress: self.egress,
            private_network: self.private_network,
            runtime: self.runtime,
            isolation: self.isolation,
        }
        .memory_mib(supervisor_mib, network_mib)
    }
}

pub struct Request<'a> {
    pub demand: &'a Demand,
    pub workload: Option<WorkloadId>,
    pub restarting: Option<InstanceId>,
}

pub struct Node<'a> {
    pub candidate: &'a Candidate,
    pub unavailable: bool,
    pub reserved: Reservations,
}

// An instance a worker holds, or one a plan would add, which has no ID yet.
pub struct Resident {
    pub id: Option<InstanceId>,
    pub worker: NodeId,
    pub workload: Option<WorkloadId>,
    pub demand: Demand,
    pub dormant: bool,
}

// Everything placement reads from the store, gathered before any scoring.
pub struct Inputs<'a> {
    pub storage_node: Option<NodeId>,
    pub nodes: Vec<Node<'a>>,
    pub residents: Vec<Resident>,
}

// Queued work explains, worker by worker, whether it waits for capacity or
// for a capable worker.
pub fn score(inputs: &Inputs<'_>, request: &Request<'_>) -> Result<NodeId, Refusal> {
    let mut choices = Vec::new();
    let mut rejected = Vec::new();
    for node in &inputs.nodes {
        match evaluate(inputs, node, request) {
            Ok(choice) => choices.push(choice),
            Err(rejection) => rejected.push(WorkerRejection {
                node: node.candidate.node,
                rejection,
            }),
        }
    }

    choices.sort_unstable();
    choices
        .first()
        .map(|(_, _, node)| *node)
        .ok_or_else(|| Refusal::new(rejected))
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
    if let Some(missing) = missing_capability(report, capabilities, request.demand) {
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
    demand: &Demand,
) -> Option<Rejection> {
    let gvisor = demand.isolation == Isolation::Gvisor;
    if !report.has(Capability::Execution) || !report.native_platform() {
        Some(Rejection::Execution)
    } else if !report.runtimes.contains(&demand.runtime) {
        Some(Rejection::Runtime)
    } else if (gvisor && !report.has(Capability::Gvisor))
        || (gvisor && demand.resources.gpus > 0 && !report.has(Capability::GvisorGpus))
        || (demand.runtime == Runtime::Docker && demand.isolation < report.minimum_isolation)
    {
        Some(Rejection::Isolation)
    } else if usize::from(demand.resources.gpus) > report.capacity.gpus {
        Some(Rejection::Gpus)
    } else if demand.workspaces && !report.has(Capability::WorkspaceData) {
        Some(Rejection::Workspaces)
    } else if demand.private_network && !report.serves_private_networks() {
        Some(Rejection::PrivateNetwork)
    } else if demand.egress.policy().is_some() && !report.has(Capability::RestrictedEgress) {
        Some(Rejection::RestrictedEgress)
    } else if demand.egress.public() && !capabilities.public_egress {
        Some(Rejection::PublicEgress)
    } else if demand.published_ports && !report.serves_ingress() {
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
    let demand = request.demand;
    let memory = |instance: &Demand| {
        instance.memory_mib(capabilities.overhead_mib, capabilities.public_egress_mib)
    };
    let authority_memory = report.egress_authority_memory_mib();
    let mut cpu = u64::from(demand.resources.vcpus);
    let mut gpus = usize::from(demand.resources.gpus);
    let mut ram = memory(demand)
        .saturating_add(authority_memory)
        .saturating_add(peer_memory)
        .saturating_add(node.reserved.memory_mib);
    let writable = if request.restarting.is_none() {
        mib(u64::from(demand.resources.writable_mib))
    } else {
        0
    };
    let mut disk = writable.saturating_add(node.reserved.disk_bytes);
    let mut active = 0;
    let mut siblings = 0;
    for resident in &inputs.residents {
        if resident.worker != node.candidate.node {
            continue;
        }

        let restarting = resident.id.is_some() && resident.id == request.restarting;
        active += 1;
        siblings +=
            usize::from(request.workload.is_some() && resident.workload == request.workload);
        if !restarting {
            gpus += usize::from(resident.demand.resources.gpus);
        }

        if !restarting && !resident.dormant {
            cpu = cpu.saturating_add(u64::from(resident.demand.resources.vcpus));
            ram = ram.saturating_add(memory(&resident.demand));
        }

        disk = disk.saturating_add(mib(u64::from(resident.demand.resources.writable_mib)));
    }

    // Available disk already excludes allocated backing. Charging complete
    // allocations again is conservative while reports contain no per-file usage.
    let reservations = Reservations {
        memory_mib: ram,
        disk_bytes: disk,
    };
    let short = if active + i64::from(request.restarting.is_none()) > ACTIVE_CAPACITY {
        Some(Resource::Instances)
    } else if cpu > capacity.logical_cpus as u64 {
        Some(Resource::Cpu)
    } else if gpus > capacity.gpus {
        Some(Resource::Gpus)
    } else if !reservations.fits_memory(capacity.memory_total_mib, 0)
        || !Reservations::default().fits_memory(capacity.memory_available_mib, memory(demand))
    {
        Some(Resource::Memory)
    } else if !reservations.fits_disk(capacity.storage_available_bytes, 0) {
        Some(Resource::Disk)
    } else {
        None
    };
    match short {
        Some(resource) => Err(Rejection::Capacity { resource }),
        None => Ok((siblings, cpu)),
    }
}

pub fn labels_match(required: &Labels, report: &Report) -> bool {
    report
        .scheduling
        .as_ref()
        .is_some_and(|capabilities| capabilities.labels.contains(required))
}
