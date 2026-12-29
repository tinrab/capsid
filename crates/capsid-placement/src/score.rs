use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
};

use capsid_core::{len_u64, units::mib};
use capsid_model::{
    EgressPolicy, InstanceId, InstanceSpec, Launch, NodeId, ProjectId, PublishedPort, Resources,
    Runtime, WorkloadId,
    cluster::{Labels, Marks},
    dataset,
    execution::ACTIVE_CAPACITY,
    gpu::{Gpu, Kind, Kinds},
    placement::{GpuRoom, Priority, Refusal, Rejection, Resource, Rules, WorkerRejection},
};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    node::{Capability, Ingress, Report, Scheduling},
    reservation::{Footprint, Reservations},
};

const PER_MILLE: u64 = 1000;

const PERCENT: u64 = 100;

#[derive(Debug, Clone)]
pub struct Candidate {
    pub node: NodeId,

    pub marks: Marks,

    pub report: Report,
}

// What placement reads of an instance: a resolved spec, or the launch of a
// revision whose image a plan has not resolved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Demand {
    pub resources: Resources,

    pub egress: EgressPolicy,

    pub private_network: bool,

    pub runtime: Runtime,

    pub workspaces: bool,

    // What it needs at once beyond the memory that it reserves, as one that
    // wakes does.
    #[serde(default)]
    pub filled_mib: u64,

    // Bound on the worker's own host, unless the instance is a service's
    // replica, whose service listens for it.
    #[serde(default)]
    pub published_ports: Vec<PublishedPort>,

    // `None` until an image reference is resolved.
    #[serde(default)]
    pub image: Option<ContentDigest>,

    #[serde(default)]
    pub image_mib: u64,

    // The versions of datasets that it reads, by their manifests, with sizes.
    #[serde(default)]
    pub datasets: BTreeMap<ContentDigest, u64>,

    // The kind of GPU that placement chose, once it has.
    #[serde(default)]
    pub gpu_kind: Option<Kind>,

    // The kinds that its project may use now.
    #[serde(default)]
    pub gpu_kinds: Kinds,

    // Volumes the first placement of a stateful replica creates on the worker.
    #[serde(default)]
    pub volumes_mib: u64,

    // It sleeps, and takes no memory until it wakes.
    #[serde(default)]
    pub dormant: bool,

    #[serde(default)]
    pub priority: Priority,

    #[serde(default)]
    pub preemptible: bool,
}

// A spec and a launch name what they ask for alike, but only a spec's image is
// resolved.
macro_rules! demand {
    ($from:expr, $egress:expr, $image:expr, $image_mib:expr) => {
        Demand {
            resources: $from.resources.clone(),
            egress: $egress,
            private_network: $from.private_network.is_some(),
            runtime: $from.runtime,
            workspaces: !$from.workspaces.is_empty(),
            filled_mib: 0,
            published_ports: $from.published_ports.clone(),
            image: $image,
            image_mib: $image_mib,
            datasets: versions(&$from.datasets),
            gpu_kind: None,
            gpu_kinds: Kinds::ALL,
            volumes_mib: 0,
            dormant: false,
            priority: $from.priority,
            preemptible: $from.preemptible,
        }
    };
}

impl From<&InstanceSpec> for Demand {
    fn from(spec: &InstanceSpec) -> Self {
        demand!(spec, spec.egress, Some(spec.image.clone()), spec.image_mib)
    }
}

impl TryFrom<&Launch> for Demand {
    type Error = capsid_model::Error;

    fn try_from(launch: &Launch) -> capsid_model::Result<Self> {
        Ok(demand!(launch, launch.egress.policy()?, None, 0))
    }
}

fn versions(mounts: &[dataset::Mount]) -> BTreeMap<ContentDigest, u64> {
    mounts
        .iter()
        .filter_map(dataset::Mount::content)
        .map(|(_, content)| (content.manifest.clone(), content.mib))
        .collect()
}

impl Demand {
    // What the instance takes of a worker that spends this much on each
    // supervisor and on each network of an instance.
    pub fn reservations(&self, supervisor_mib: u64, network_mib: u64) -> Reservations {
        if self.dormant {
            return Reservations::default();
        }

        Footprint::from(self).reservations(supervisor_mib, network_mib)
    }
}

pub struct Request<'a> {
    pub demand: &'a Demand,

    pub workload: Option<WorkloadId>,

    pub restarting: Option<InstanceId>,

    pub rules: &'a Rules,

    // The taints the instance tolerates: its own and its project's.
    pub tolerate: &'a Labels,

    // The workloads its rules avoid, by ID.
    pub avoid: &'a [WorkloadId],

    // The workers it may run on; `None` for all of them.
    pub nodes: Option<&'a BTreeSet<NodeId>>,

    // Whether this is a pool's member, which displaces no other pool's.
    pub yields: bool,
}

impl Request<'_> {
    pub(crate) fn allows(&self, node: &Node<'_>) -> bool {
        self.nodes
            .is_none_or(|nodes| nodes.contains(&node.candidate.node))
    }
}

pub struct Node<'a> {
    pub candidate: &'a Candidate,

    pub unavailable: bool,

    pub reserved: Reservations,
}

// What a resident is, which decides whether it counts and may be displaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    // Counts against the worker; preemption never displaces it.
    Fixed,

    // An instance preemption may stop for one of a higher priority.
    Displaceable,

    // A pool's member that nobody claimed, which any other work may displace.
    Yielding,

    // Holds no resources now, such as a job group's member waiting its turn.
    Dormant,

    // Room kept for an instance that is yet to be placed: it preempted others,
    // waited long, or goes first.
    Held,
}

// An instance a worker holds, or one a plan would add, which has no ID yet.
pub struct Resident {
    pub id: Option<InstanceId>,

    pub worker: NodeId,

    pub project: ProjectId,

    pub workload: Option<WorkloadId>,

    // The workload whose disruption budget stopping this resident spends.
    pub budget: Option<WorkloadId>,

    pub demand: Demand,

    // What it has beyond the memory that it reserved, where somebody asked
    // whether its sleep makes room.
    pub granted_mib: u64,

    pub standing: Standing,
}

// Everything placement reads from the store, gathered before any scoring.
pub struct Inputs<'a> {
    pub storage_node: Option<NodeId>,

    pub nodes: Vec<Node<'a>>,

    pub residents: Vec<Resident>,

    // A stateful workload's replicas by worker, counted by the volumes its
    // ordinals own there rather than by running instances.
    pub siblings: Option<BTreeMap<NodeId, usize>>,

    // How many replicas each budgeted workload may lose now.
    pub spare: BTreeMap<WorkloadId, u16>,

    // The images that instances of each worker ran of late, which it likely
    // still has.
    pub images: BTreeMap<NodeId, BTreeSet<ContentDigest>>,

    // The versions of datasets, by their manifests, that instances of each
    // worker read of late.
    pub datasets: BTreeMap<NodeId, BTreeSet<ContentDigest>>,
}

// The worker for an instance, and the kind of GPU that it gets there.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Choice {
    pub node: NodeId,

    pub gpu: Option<Kind>,
}

// The instances to stop so that a worker takes the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Preemption {
    pub choice: Choice,

    pub victims: Vec<InstanceId>,
}

// How a worker ranks once the hard rules accept it. Ranks compare field by
// field in this order, and the lowest wins.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Rank {
    // The place of the worker's kind of GPU in the request's order.
    gpu_preference: usize,

    preferences: Reverse<u32>,

    // The replicas on the workers that share its spread value.
    spread: usize,

    siblings: usize,

    // The fewest go first, so that whole hosts stay free for large requests,
    // and work without a GPU goes to hosts without one.
    gpus_left: u64,

    shares_cpus: bool,

    // A dataset is usually larger than an image.
    missing_datasets_mib: u64,

    lacks_image: bool,

    promised_cpus_per_mille: u64,

    choice: Choice,
}

// Queued work explains, worker by worker, whether it waits for capacity or
// for a capable worker.
pub fn score(inputs: &Inputs<'_>, request: &Request<'_>) -> Result<Choice, Refusal> {
    let mut choices = Vec::new();
    let mut rejected = Vec::new();
    for node in inputs.nodes.iter().filter(|node| request.allows(node)) {
        match evaluate(inputs, node, request, &[]) {
            Ok(rank) => choices.push(rank),
            Err(rejection) => {
                let gpus = match rejection {
                    Rejection::Gpus
                    | Rejection::Capacity {
                        resource: Resource::Gpus,
                    } => gpu_rooms(inputs, node, request),
                    _ => Vec::new(),
                };
                rejected.push(WorkerRejection {
                    node: node.candidate.node,
                    rejection,
                    gpus,
                });
            }
        }
    }

    choices
        .into_iter()
        .min()
        .map(|rank| rank.choice)
        .ok_or_else(|| Refusal::new(rejected))
}

// A worker where stopping waiting pool members, or displaceable instances of a
// lower priority, would make room, when lack of room alone refuses the request:
// the one with the fewest victims in use, then the fewest of all, then the one
// whose highest victim priority is lowest. The caller marks as displaceable only
// the residents the request may stop.
pub fn preempt(inputs: &Inputs<'_>, request: &Request<'_>) -> Option<Preemption> {
    let mut found: Option<((usize, usize, Priority, NodeId), Preemption)> = None;
    for node in inputs.nodes.iter().filter(|node| request.allows(node)) {
        if !matches!(
            evaluate(inputs, node, request, &[]),
            Err(Rejection::Capacity { .. })
        ) {
            continue;
        }

        let mut eligible: Vec<&Resident> = inputs
            .residents
            .iter()
            .filter(|resident| {
                resident.worker == node.candidate.node
                    && resident.id.is_some()
                    && match resident.standing {
                        Standing::Yielding => !request.yields,
                        Standing::Displaceable => {
                            resident.demand.priority < request.demand.priority
                        }
                        _ => false,
                    }
            })
            .collect();
        // The lowest priorities go first, and the largest of each first, so
        // that few instances stop.
        eligible.sort_by_key(|resident| {
            let resources = &resident.demand.resources;
            (
                resident.standing != Standing::Yielding,
                resident.demand.priority,
                Reverse(resources.memory_mib),
                Reverse(resources.vcpus),
                resident.id,
            )
        });
        let mut victims = Vec::new();
        let mut spare = inputs.spare.clone();
        for resident in eligible {
            if let Some(workload) = resident.budget {
                let spare = spare.entry(workload).or_default();
                if *spare == 0 {
                    continue;
                }

                *spare -= 1;
            }

            victims.extend(resident.id);
            let Ok(Rank { choice, .. }) = evaluate(inputs, node, request, &victims) else {
                continue;
            };
            // Some were passed on the way whose stop makes no room, such as
            // ones without the GPU that is missing. The most important of
            // them are spared first.
            for id in victims.clone().into_iter().rev() {
                let fewer: Vec<_> = victims.iter().copied().filter(|&kept| kept != id).collect();
                if evaluate(inputs, node, request, &fewer).is_ok_and(|rank| rank.choice == choice) {
                    victims = fewer;
                }
            }

            let in_use: Vec<_> = inputs
                .residents
                .iter()
                .filter(|resident| {
                    resident.standing != Standing::Yielding
                        && resident.id.is_some_and(|id| victims.contains(&id))
                })
                .map(|resident| resident.demand.priority)
                .collect();
            let highest = in_use.iter().max().copied().unwrap_or_default();
            let key = (in_use.len(), victims.len(), highest, node.candidate.node);
            if found.as_ref().is_none_or(|(best, _)| key < *best) {
                found = Some((key, Preemption { choice, victims }));
            }

            break;
        }
    }
    found.map(|(_, preemption)| preemption)
}

// The worker to keep free for a request that waited long: one that takes it
// once the `ending` instances there are done, where the fewest CPUs have to
// become free. At most half of the workers are kept free at a time.
pub fn reserve(
    inputs: &Inputs<'_>,
    request: &Request<'_>,
    ending: &BTreeSet<InstanceId>,
) -> Option<Choice> {
    let kept: BTreeSet<NodeId> = inputs
        .residents
        .iter()
        .filter(|resident| resident.standing == Standing::Held)
        .map(|resident| resident.worker)
        .collect();
    if kept.len() >= inputs.nodes.len().div_ceil(2) {
        return None;
    }

    inputs
        .nodes
        .iter()
        .filter(|node| request.allows(node) && !kept.contains(&node.candidate.node))
        .filter_map(|node| {
            let leaving: Vec<&Resident> = inputs
                .residents
                .iter()
                .filter(|resident| {
                    resident.worker == node.candidate.node
                        && resident.id.is_some_and(|id| ending.contains(&id))
                })
                .collect();
            let excluded: Vec<InstanceId> =
                leaving.iter().filter_map(|resident| resident.id).collect();
            let Rank { choice, .. } = evaluate(inputs, node, request, &excluded).ok()?;
            let vcpus: u64 = leaving
                .iter()
                .map(|resident| u64::from(resident.demand.resources.vcpus))
                .sum();
            Some((vcpus, choice))
        })
        .min()
        .map(|(_, choice)| choice)
}

// The rank of a worker that may take the request once `excluded` stop, or
// why it may not.
pub(crate) fn evaluate(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    request: &Request<'_>,
    excluded: &[InstanceId],
) -> Result<Rank, Rejection> {
    let report = &node.candidate.report;
    if node.unavailable {
        return Err(Rejection::Unavailable);
    }

    if let Some(storage) = inputs.storage_node
        && (storage != node.candidate.node || !report.has(Capability::Volumes))
    {
        return Err(Rejection::Storage);
    }

    let Eligible {
        capabilities,
        peer_memory,
    } = eligible(report, request.demand)?;
    if request.workload.is_some() {
        publishes(report, request.demand)?;
    }

    let siblings = siblings(inputs, node.candidate.node, request, excluded);
    // The rules choose where an instance goes, so one that restarts where it
    // is stays even after its worker gains a taint or loses a label.
    let staying = request.restarting.is_some_and(|id| {
        inputs
            .residents
            .iter()
            .any(|resident| resident.id == Some(id) && resident.worker == node.candidate.node)
    });
    if !staying {
        rules(inputs, node, request, excluded, siblings)?;
    }

    host_ports(inputs, node.candidate.node, request, excluded)?;
    let gpus = choose_gpus(inputs, node, request, excluded)?;
    let cpu = load(inputs, node, capabilities, peer_memory, request, excluded)?;
    let capacity = &report.capacity;
    let (gpu_preference, gpus_left, gpu) = match gpus {
        Some((preference, left, kind)) => (preference, left, Some(kind)),
        None => (0, len_u64(capacity.gpus.len()), None),
    };
    Ok(Rank {
        gpu_preference,
        preferences: Reverse(request.rules.preference(&node.candidate.marks.labels)),
        spread: spread(inputs, node, request),
        siblings,
        gpus_left,
        shares_cpus: cpu > len_u64(capacity.logical_cpus),
        missing_datasets_mib: missing_datasets_mib(inputs, node, request.demand),
        lacks_image: !has_image(inputs, node, request.demand),
        promised_cpus_per_mille: cpu.saturating_mul(PER_MILLE) / capacity.vcpus.max(1),
        choice: Choice {
            node: node.candidate.node,
            gpu,
        },
    })
}

struct Eligible<'a> {
    capabilities: &'a Scheduling,

    // What the worker keeps for its peer network.
    peer_memory: u64,
}

// Whether the worker is one that could run `demand` at all.
fn eligible<'a>(report: &'a Report, demand: &Demand) -> Result<Eligible<'a>, Rejection> {
    let capabilities = report.scheduling.as_ref().ok_or(Rejection::Execution)?;
    let peer_memory = peer_memory(report)?;
    match missing_capability(report, capabilities, demand) {
        Some(missing) => Err(missing),
        None => Ok(Eligible {
            capabilities,
            peer_memory,
        }),
    }
}

// Whether a service could reach the ports of its replica on the worker.
fn publishes(report: &Report, demand: &Demand) -> Result<(), Rejection> {
    if !demand.published_ports.is_empty() && !report.serves_ingress() {
        return Err(Rejection::Ingress);
    }
    Ok(())
}

fn marked(marks: &Marks, labels: &Labels, tolerate: &Labels) -> Result<(), Rejection> {
    if !marks.labels.contains(labels) {
        return Err(Rejection::Labels);
    }

    if !tolerate.contains(&marks.taints) {
        return Err(Rejection::Taint);
    }
    Ok(())
}

// Whether `candidate` could ever hold `demand`: it has the capabilities the
// demand needs, every one of `labels`, and only taints in `tolerate`. A
// system workload covers the workers that pass, whatever room they have now.
pub fn covers(
    candidate: &Candidate,
    demand: &Demand,
    labels: &Labels,
    tolerate: &Labels,
) -> Result<(), Rejection> {
    let report = &candidate.report;
    eligible(report, demand)?;
    publishes(report, demand)?;
    marked(&candidate.marks, labels, tolerate)
}

// The hard rules: the worker's labels and taints, the replicas it already
// holds, and the workloads the request avoids.
fn rules(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    request: &Request<'_>,
    excluded: &[InstanceId],
    siblings: usize,
) -> Result<(), Rejection> {
    if request
        .rules
        .node
        .is_some_and(|named| named != node.candidate.node)
    {
        return Err(Rejection::Node);
    }

    marked(
        &node.candidate.marks,
        &request.rules.labels,
        request.tolerate,
    )?;
    if request
        .rules
        .max_per_worker
        .is_some_and(|max| siblings >= usize::from(max.get()))
    {
        return Err(Rejection::MaxPerWorker);
    }

    let avoided = inputs.residents.iter().any(|resident| {
        resident.worker == node.candidate.node
            && resident.standing != Standing::Held
            && resident
                .workload
                .is_some_and(|workload| request.avoid.contains(&workload))
            && !resident.id.is_some_and(|id| excluded.contains(&id))
    });
    if avoided {
        return Err(Rejection::Avoided);
    }
    Ok(())
}

// Whether the ports the request binds on the worker's host are free.
fn host_ports(
    inputs: &Inputs<'_>,
    worker: NodeId,
    request: &Request<'_>,
    excluded: &[InstanceId],
) -> Result<(), Rejection> {
    if request.workload.is_some() || request.demand.published_ports.is_empty() {
        return Ok(());
    }

    let taken = inputs.residents.iter().any(|resident| {
        resident.worker == worker
            && resident.workload.is_none()
            && resident.standing != Standing::Dormant
            && resident
                .id
                .is_none_or(|id| Some(id) != request.restarting && !excluded.contains(&id))
            && resident.demand.published_ports.iter().any(|held| {
                request
                    .demand
                    .published_ports
                    .iter()
                    .any(|wanted| wanted.collides(held))
            })
    });
    if taken {
        return Err(Rejection::HostPort);
    }
    Ok(())
}

// The request's workload's replicas on `worker`, not counting the instance
// that restarts or those that would stop.
fn siblings(
    inputs: &Inputs<'_>,
    worker: NodeId,
    request: &Request<'_>,
    excluded: &[InstanceId],
) -> usize {
    if let Some(siblings) = &inputs.siblings {
        return siblings.get(&worker).copied().unwrap_or_default();
    }

    let Some(workload) = request.workload else {
        return 0;
    };
    inputs
        .residents
        .iter()
        .filter(|resident| {
            resident.worker == worker
                && resident.workload == Some(workload)
                && resident
                    .id
                    .is_none_or(|id| Some(id) != request.restarting && !excluded.contains(&id))
        })
        .count()
}

// The replicas on every worker that shares this one's value of the spread
// label; a worker without the label shares it with the others that lack it.
fn spread(inputs: &Inputs<'_>, node: &Node<'_>, request: &Request<'_>) -> usize {
    let Some(key) = &request.rules.spread else {
        return 0;
    };
    let value = |node: &Node<'_>| node.candidate.marks.labels.get(key).map(str::to_owned);
    let own = value(node);
    inputs
        .nodes
        .iter()
        .filter(|other| value(other) == own)
        .map(|other| siblings(inputs, other.candidate.node, request, &[]))
        .sum()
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
    if !report.has(Capability::Execution) || !report.native_platform() {
        Some(Rejection::Execution)
    } else if !report.runtimes.contains(&demand.runtime) {
        Some(Rejection::Runtime)
    } else if !offers_gpus(report, demand) {
        Some(Rejection::Gpus)
    } else if demand.workspaces && !report.has(Capability::WorkspaceData) {
        Some(Rejection::Workspaces)
    } else if demand.private_network && !report.serves_private_networks() {
        Some(Rejection::PrivateNetwork)
    } else if demand.egress.policy().is_some() && !report.has(Capability::RestrictedEgress) {
        Some(Rejection::RestrictedEgress)
    } else if demand.egress.public()
        && !capabilities.public_egress
        // It shares the host's network.
        && demand.runtime != Runtime::Host
    {
        Some(Rejection::PublicEgress)
    } else {
        None
    }
}

// The GPUs of the worker that would do for the request, with how much it
// prefers each.
fn suitable<'a>(
    report: &'a Report,
    demand: &'a Demand,
) -> impl Iterator<Item = (usize, &'a Gpu)> + 'a {
    report
        .capacity
        .gpus
        .iter()
        .filter(|gpu| gpu.offered(demand.runtime) && demand.gpu_kinds.contains(&gpu.kind))
        .filter_map(|gpu| {
            let wanted = demand.resources.gpu.as_ref()?;
            let preference = wanted.preference(&gpu.kind, gpu.memory_mib)?;
            Some((preference, gpu))
        })
}

fn offers_gpus(report: &Report, demand: &Demand) -> bool {
    let mut kinds: BTreeMap<&Kind, u8> = BTreeMap::new();
    for (_, gpu) in suitable(report, demand) {
        let count = kinds.entry(&gpu.kind).or_default();
        *count = count.saturating_add(1);
    }

    let wanted = demand.resources.gpu_count();
    wanted == 0 || kinds.into_values().any(|count| count >= wanted)
}

// The kind of GPU the instance gets on this worker, with its place in the
// request's order and how many GPUs of the kind stay free.
fn choose_gpus(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    request: &Request<'_>,
    excluded: &[InstanceId],
) -> Result<Option<(usize, u64, Kind)>, Rejection> {
    let demand = request.demand;
    let wanted = u64::from(demand.resources.gpu_count());
    if wanted == 0 {
        return Ok(None);
    }

    let mut best = None;
    let mut refusal = Rejection::Capacity {
        resource: Resource::Gpus,
    };
    for (kind, room) in gpus_by_kind(inputs, node, request, excluded) {
        let Some(left) = room.free.checked_sub(wanted + room.promised) else {
            continue;
        };
        match left.checked_sub(room.held) {
            Some(left) => {
                let choice = (room.preference, left, kind.clone());
                if best.as_ref().is_none_or(|best| choice < *best) {
                    best = Some(choice);
                }
            }
            None => refusal = Rejection::Held,
        }
    }
    best.map(Some).ok_or(refusal)
}

// The GPUs of one kind on a worker that would do for a request.
#[derive(Default)]
struct KindUsage {
    preference: usize,

    usable: u64,

    free: u64,

    // For instances that were placed here and have no GPU yet.
    promised: u64,

    // For work that goes first.
    held: u64,
}

fn gpus_by_kind<'a>(
    inputs: &Inputs<'_>,
    node: &'a Node<'_>,
    request: &'a Request<'_>,
    excluded: &[InstanceId],
) -> BTreeMap<&'a Kind, KindUsage> {
    let report = &node.candidate.report;
    let residents = || {
        inputs
            .residents
            .iter()
            .filter(|resident| resident.worker == node.candidate.node)
    };
    // A container keeps its GPUs until it is removed; other runtimes give them
    // back at a stop.
    let released = |holder: InstanceId| {
        Some(holder) == request.restarting
            || excluded.contains(&holder)
                && residents().any(|resident| {
                    resident.id == Some(holder) && resident.demand.runtime != Runtime::Docker
                })
    };
    let mut kinds: BTreeMap<&Kind, KindUsage> = BTreeMap::new();
    for (preference, gpu) in suitable(report, request.demand) {
        let usage = kinds.entry(&gpu.kind).or_default();
        usage.preference = preference;
        usage.usable += 1;
        usage.free += u64::from(gpu.holder.is_none_or(released));
    }

    let promised = |kind: &Kind, held: bool| -> u64 {
        residents()
            .filter(|resident| {
                resident.demand.gpu_kind.as_ref() == Some(kind)
                    && resident.standing != Standing::Dormant
                    && (resident.standing == Standing::Held) == held
                    && resident.id.is_none_or(|id| {
                        Some(id) != request.restarting
                            && !excluded.contains(&id)
                            && report
                                .capacity
                                .gpus
                                .iter()
                                .all(|gpu| gpu.holder != Some(id))
                    })
            })
            .map(|resident| u64::from(resident.demand.resources.gpu_count()))
            .sum()
    };
    for (kind, usage) in &mut kinds {
        usage.promised = promised(kind, false);
        usage.held = promised(kind, true);
    }
    kinds
}

// What a refused request hears about the kinds it named, or, when any would
// do, about all that the worker has.
fn gpu_rooms(inputs: &Inputs<'_>, node: &Node<'_>, request: &Request<'_>) -> Vec<GpuRoom> {
    let kinds = gpus_by_kind(inputs, node, request, &[]);
    let room = |kind: &Kind| {
        let usage = kinds.get(kind);
        GpuRoom {
            kind: kind.clone(),
            usable: usage.map_or(0, |usage| usage.usable),
            free: usage.map_or(0, |usage| {
                usage.free.saturating_sub(usage.promised + usage.held)
            }),
        }
    };
    match &request.demand.resources.gpu {
        Some(wanted) if !wanted.kinds.is_empty() => wanted.kinds.iter().map(room).collect(),
        _ => kinds.keys().map(|kind| room(kind)).collect(),
    }
}

// The CPUs and memory that work without a GPU leaves alone on this worker: the
// part of them that the operator set aside, for each GPU that nobody has.
fn kept_for_gpus(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    capabilities: &Scheduling,
    request: &Request<'_>,
) -> (u64, u64) {
    let capacity = &node.candidate.report.capacity;
    let gpus = len_u64(capacity.gpus.len());
    if gpus == 0 || request.demand.resources.gpu.is_some() || request.restarting.is_some() {
        return (0, 0);
    }

    let offered = capacity
        .gpus
        .iter()
        .filter(|gpu| gpu.runtimes.iter().any(|&runtime| gpu.offered(runtime)))
        .count();
    let used: u64 = inputs
        .residents
        .iter()
        .filter(|resident| {
            resident.worker == node.candidate.node && resident.standing != Standing::Dormant
        })
        .map(|resident| u64::from(resident.demand.resources.gpu_count()))
        .sum();
    let free = len_u64(offered).saturating_sub(used);
    let part = |total: u64| {
        total.saturating_mul(u64::from(capabilities.gpu_headroom_percent)) * free / (gpus * PERCENT)
    };
    (part(capacity.vcpus), part(capacity.memory_total_mib))
}

// What the worker must still copy of the datasets.
fn missing_datasets_mib(inputs: &Inputs<'_>, node: &Node<'_>, demand: &Demand) -> u64 {
    let held = inputs.datasets.get(&node.candidate.node);
    demand
        .datasets
        .iter()
        .filter(|(manifest, _)| !held.is_some_and(|held| held.contains(*manifest)))
        .map(|(_, mib)| mib)
        .sum()
}

fn has_image(inputs: &Inputs<'_>, node: &Node<'_>, demand: &Demand) -> bool {
    demand.image.as_ref().is_some_and(|image| {
        inputs
            .images
            .get(&node.candidate.node)
            .is_some_and(|images| images.contains(image))
    })
}

// What the residents of a worker use.
#[derive(Default)]
struct Usage {
    active: u64,

    cpu: u64,

    held: Reservations,
}

impl Usage {
    fn add(&mut self, demand: &Demand, memory: Reservations, restarting: bool, dormant: bool) {
        if !dormant {
            self.active += 1;
        }

        if !restarting && !dormant {
            self.cpu = self.cpu.saturating_add(u64::from(demand.resources.vcpus));
            self.held += memory;
        }

        self.held += Reservations {
            disk_bytes: mib(u64::from(demand.resources.writable_mib)),
            ..Reservations::default()
        };
    }
}

// Returns the node's committed CPUs with this instance added, or a capacity
// rejection; `Held` when only room held for a preemption is missing.
fn load(
    inputs: &Inputs<'_>,
    node: &Node<'_>,
    capabilities: &Scheduling,
    peer_memory: u64,
    request: &Request<'_>,
    excluded: &[InstanceId],
) -> Result<u64, Rejection> {
    let report = &node.candidate.report;
    let capacity = &report.capacity;
    let demand = request.demand;
    let memory = |instance: &Demand| {
        instance.reservations(capabilities.overhead_mib, capabilities.public_egress_mib)
    };
    let needed = memory(demand);
    let writable = if request.restarting.is_none() {
        mib(u64::from(demand.resources.writable_mib))
    } else {
        0
    };
    let mut own = Usage {
        active: u64::from(request.restarting.is_none()),
        cpu: u64::from(demand.resources.vcpus),
        held: needed
            + node.reserved
            + Reservations {
                memory_mib: report
                    .egress_authority_memory_mib()
                    .saturating_add(peer_memory),
                burst_mib: 0,
                disk_bytes: writable
                    .saturating_add(mib(demand.volumes_mib))
                    .saturating_add(if has_image(inputs, node, demand) {
                        0
                    } else {
                        mib(demand.image_mib)
                    })
                    .saturating_add(mib(missing_datasets_mib(inputs, node, demand))),
            },
    };
    let mut held = Usage::default();
    // What the worker reports as available lacks the memory of those that stop,
    // and what it reports as granted has it.
    let mut freed_mib = 0_u64;
    let mut returned_mib = 0_u64;
    for resident in &inputs.residents {
        if resident.worker != node.candidate.node {
            continue;
        }

        if resident.id.is_some_and(|id| excluded.contains(&id)) {
            freed_mib = freed_mib.saturating_add(memory(&resident.demand).memory_mib);
            returned_mib = returned_mib.saturating_add(resident.granted_mib);
            continue;
        }

        let restarting = resident.id.is_some() && resident.id == request.restarting;
        let usage = if resident.standing == Standing::Held {
            &mut held
        } else {
            &mut own
        };
        usage.add(
            &resident.demand,
            memory(&resident.demand),
            restarting,
            resident.standing == Standing::Dormant,
        );
    }

    let mut room = capacity.room();
    room.available_mib = room
        .available_mib
        .saturating_add(freed_mib)
        .saturating_add(returned_mib)
        .min(room.memory_mib);
    room.granted_mib = room.granted_mib.saturating_sub(returned_mib);
    let room = room.with_grant(if demand.dormant { 0 } else { demand.filled_mib });
    let short = |usage: &Usage| {
        if usage.active > ACTIVE_CAPACITY {
            Some(Resource::Instances)
        } else if usage.cpu > capacity.vcpus {
            Some(Resource::Cpu)
        } else if let Some(resource) = room.shortage(usage.held, needed) {
            Some(resource)
        } else if !usage.held.fits_disk(capacity.storage_available_bytes, 0) {
            // Available disk already excludes allocated backing. Charging
            // complete allocations again is conservative while reports contain
            // no per-file usage.
            Some(Resource::Disk)
        } else {
            None
        }
    };
    if let Some(resource) = short(&own) {
        return Err(Rejection::Capacity { resource });
    }

    let total = Usage {
        active: own.active + held.active,
        cpu: own.cpu.saturating_add(held.cpu),
        held: own.held + held.held,
    };
    if short(&total).is_some() {
        return Err(Rejection::Held);
    }

    let (kept_vcpus, kept_mib) = kept_for_gpus(inputs, node, capabilities, request);
    if short(&Usage {
        cpu: total.cpu.saturating_add(kept_vcpus),
        held: total.held
            + Reservations {
                memory_mib: kept_mib,
                ..Reservations::default()
            },
        ..total
    })
    .is_some()
    {
        return Err(Rejection::GpuRoom);
    }
    Ok(own.cpu)
}
