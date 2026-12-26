use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    time::{Duration, Instant},
};

use capsid_core::units::{MINUTE_MS, SECOND_MS};
use capsid_database::{Result, records};
use capsid_model::{
    Instance, InstanceId, Name, NodeId, ProjectId, RequestId, WorkloadId,
    cluster::Labels,
    gpu,
    placement::{Blocked, Class, Kind, Pending, Refusal, Rejection, Resource, Rules},
    time::UnixMillis,
    workload::{State, Workload},
};
use capsid_placement::{self as placement, Demand, Inputs, Request, Resident, Standing};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore, autoscale, failure, functions, instances, pools, projects, workloads,
    },
    scope::Scope,
};

// Whoever waits tries again every second. An entry that nobody tried for this
// long was cancelled, or waits for something else than room by now.
const ENTRY_TTL: Duration = Duration::from_secs(10);

// How many of the entries ahead a placement leaves room for.
const LOOK_AHEAD: usize = 64;

// A request that was passed over for this long gets a worker of its own to
// wait for.
pub(crate) const LONG_WAIT_MS: u64 = 5 * MINUTE_MS;

// Each of these raises a request's priority by one.
const AGING_MS: u64 = 30 * SECOND_MS;

// After this long, batch work counts as urgent.
const PATIENCE_MS: u64 = 10 * MINUTE_MS;

const PENDING_RUN_EXISTS: &str =
    "SELECT EXISTS(SELECT 1 FROM run_intents WHERE request = ?1 AND name IS NOT NULL)";

// Requests that wait for GPUs of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GpuWait {
    pub requests: u64,

    // When the first of them came.
    pub since: UnixMillis,
}

// What a request would start, and how much it matters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Purpose {
    pub(crate) kind: Kind,

    pub(crate) name: String,

    pub(crate) class: Class,
}

// A request that found no room.
#[derive(Debug, Clone)]
pub(crate) struct Waiting {
    pub(crate) request: RequestId,

    pub(crate) project: ProjectId,

    // The projects from the top down to its own.
    pub(crate) path: Vec<ProjectId>,

    pub(crate) purpose: Purpose,

    pub(crate) demand: Demand,

    pub(crate) rules: Rules,

    pub(crate) tolerate: Labels,

    pub(crate) avoid: Vec<WorkloadId>,

    pub(crate) workload: Option<WorkloadId>,

    pub(crate) storage_node: Option<NodeId>,

    // The sandbox that wakes, unless it is a new one.
    pub(crate) waking: Option<InstanceId>,

    // The workers its project and its target allow.
    pub(crate) nodes: BTreeSet<NodeId>,

    pub(crate) since: UnixMillis,

    pub(crate) refusal: Refusal,
}

// Lower goes first: the class, the priority with its age, the share of the
// cluster that the project has, and the time it came.
type Rank = (Class, Reverse<u64>, Vec<u64>, UnixMillis, RequestId);

impl Waiting {
    // `waited` is how long it has been passed over.
    fn rank(&self, shares: &Shares, waited: u64) -> Rank {
        let priority = u64::from(self.demand.priority.get());
        let (class, priority) = match self.purpose.class {
            Class::Spare => (Class::Spare, priority),
            Class::Batch if waited >= PATIENCE_MS => (Class::Urgent, priority + waited / AGING_MS),
            class => (class, priority + waited / AGING_MS),
        };
        (
            class,
            Reverse(priority),
            shares.of(&self.path),
            self.since,
            self.request,
        )
    }

    pub(crate) fn request(&self) -> Request<'_> {
        Request {
            demand: &self.demand,
            workload: self.workload,
            restarting: self.waking,
            rules: &self.rules,
            tolerate: &self.tolerate,
            avoid: &self.avoid,
            nodes: Some(&self.nodes),
            yields: self.purpose.class == Class::Spare || self.purpose.kind == Kind::Pool,
        }
    }

    // Whether a place for this one shows that `other` isn't stuck: it is of the
    // same project, needs no more, and matters as much.
    fn stands_for(&self, other: &Self) -> bool {
        let (own, others) = (&self.demand, &other.demand);
        self.project == other.project
            && self.purpose.class == other.purpose.class
            && own.priority <= others.priority
            && own.resources.vcpus >= others.resources.vcpus
            && own.resources.memory_mib >= others.resources.memory_mib
            && own.resources.reserved_memory_mib() >= others.resources.reserved_memory_mib()
            && own.resources.writable_mib >= others.resources.writable_mib
            && own.resources.gpu == others.resources.gpu
            && own.runtime == others.runtime
            && self.rules == other.rules
            && self.storage_node == other.storage_node
    }

    // Whether a worker without room for this one has room for `other`, which
    // asks for the same.
    fn alike(&self, other: &Self) -> bool {
        self.demand == other.demand
            && self.rules == other.rules
            && self.nodes == other.nodes
            && self.storage_node == other.storage_node
            && self.workload == other.workload
            && self.waking == other.waking
    }
}

// What a project and those below it use.
#[derive(Debug, Clone, Default)]
struct Used {
    vcpus: u64,

    memory_mib: u64,

    gpus: BTreeMap<gpu::Kind, u64>,
}

impl Used {
    fn add(&mut self, demand: &Demand) {
        let resources = &demand.resources;
        self.vcpus += u64::from(resources.vcpus);
        self.memory_mib += u64::from(resources.memory_mib);
        if let Some(kind) = &demand.gpu_kind {
            *self.gpus.entry(kind.clone()).or_default() += u64::from(resources.gpu_count());
        }
    }

    // In thousandths: of the CPUs, the memory, or one kind of GPU, whichever is
    // largest.
    fn share(&self, cluster: &Self) -> u64 {
        const WHOLE: u64 = 1000;
        let part = |used: u64, all: u64| used * WHOLE / all.max(1);
        self.gpus
            .iter()
            .map(|(kind, used)| part(*used, cluster.gpus.get(kind).copied().unwrap_or_default()))
            .chain([
                part(self.vcpus, cluster.vcpus),
                part(self.memory_mib, cluster.memory_mib),
            ])
            .max()
            .unwrap_or_default()
    }
}

// The part of the cluster that each project uses: with all projects below it,
// and alone.
#[derive(Debug, Clone, Default)]
pub(crate) struct Shares {
    subtrees: BTreeMap<ProjectId, u64>,

    own: BTreeMap<ProjectId, u64>,
}

impl Shares {
    pub(crate) fn of_inputs(connection: &Connection, inputs: &Inputs<'_>) -> Result<Self> {
        let mut cluster = Used::default();
        for node in &inputs.nodes {
            let capacity = &node.candidate.report.capacity;
            cluster.vcpus += capacity.vcpus;
            cluster.memory_mib += capacity.memory_total_mib;
            for gpu in &capacity.gpus {
                *cluster.gpus.entry(gpu.kind.clone()).or_default() += 1;
            }
        }

        let mut own: BTreeMap<ProjectId, Used> = BTreeMap::new();
        let mut subtrees: BTreeMap<ProjectId, Used> = BTreeMap::new();
        let mut paths: BTreeMap<ProjectId, Vec<ProjectId>> = BTreeMap::new();
        for resident in &inputs.residents {
            if !matches!(resident.standing, Standing::Fixed | Standing::Displaceable) {
                continue;
            }

            let path = match paths.entry(resident.project) {
                Entry::Occupied(path) => path.into_mut(),
                Entry::Vacant(entry) => {
                    entry.insert(projects::path_ids(connection, resident.project)?)
                }
            };
            for project in path {
                subtrees.entry(*project).or_default().add(&resident.demand);
            }

            own.entry(resident.project)
                .or_default()
                .add(&resident.demand);
        }

        let shares = |used: BTreeMap<ProjectId, Used>| {
            used.into_iter()
                .map(|(project, used)| (project, used.share(&cluster)))
                .collect()
        };
        Ok(Self {
            subtrees: shares(subtrees),
            own: shares(own),
        })
    }

    // Compared from the top of the tree down: what a project's whole subtree has
    // counts before what the project has in it, so that splitting work into
    // several projects gains nothing.
    fn of(&self, path: &[ProjectId]) -> Vec<u64> {
        let share = |shares: &BTreeMap<_, u64>, project| shares.get(project).copied();
        path.iter()
            .map(|project| share(&self.subtrees, project))
            .chain(path.last().map(|project| share(&self.own, project)))
            .map(Option::unwrap_or_default)
            .collect()
    }
}

struct Seen {
    entry: Waiting,

    at: Instant,
}

// An entry that got its place.
struct Served {
    entry: Waiting,

    at: UnixMillis,
}

// The requests that wait for room, in the leader's memory. All of them try
// again within seconds, so a new leader soon knows them too.
#[derive(Default)]
pub(crate) struct Queue {
    entries: BTreeMap<RequestId, Seen>,

    served: Vec<Served>,

    shares: Shares,
}

impl Queue {
    pub(crate) fn since(&self, request: RequestId) -> Option<UnixMillis> {
        self.entries.get(&request).map(|seen| seen.entry.since)
    }

    // Keeps what each project uses as a placement found it.
    pub(crate) fn measured(&mut self, shares: Shares) {
        self.shares = shares;
    }

    pub(crate) fn refused(&mut self, entry: Waiting) {
        self.entries.retain(|_, seen| seen.at.elapsed() < ENTRY_TTL);
        // Somebody may wait for a sandbox that its leader would wake for less.
        if self
            .entries
            .get(&entry.request)
            .is_some_and(|seen| seen.entry.purpose.class < entry.purpose.class)
        {
            return;
        }

        self.entries.insert(
            entry.request,
            Seen {
                entry,
                at: Instant::now(),
            },
        );
    }

    pub(crate) fn forget(&mut self, request: RequestId) {
        self.entries.remove(&request);
    }

    pub(crate) fn placed(&mut self, request: RequestId, now: UnixMillis) {
        let Some(Seen { entry, .. }) = self.entries.remove(&request) else {
            return;
        };
        self.served.retain(|served| {
            !entry.stands_for(&served.entry) && !served.at.after(PATIENCE_MS).reached_by(now)
        });
        self.served.push(Served { entry, at: now });
    }

    // How long nothing like `entry` got a place. A project whose long queue
    // moves has waited for none of it, or its oldest requests would go before
    // everything that others send.
    pub(crate) fn waited_ms(&self, entry: &Waiting, now: UnixMillis) -> u64 {
        let since = self
            .served
            .iter()
            .filter(|served| served.entry.stands_for(entry))
            .map(|served| served.at)
            .fold(entry.since, Ord::max);
        now.as_ms().saturating_sub(since.as_ms())
    }

    fn fresh(&self) -> impl Iterator<Item = &Waiting> {
        self.entries
            .values()
            .filter(|seen| seen.at.elapsed() < ENTRY_TTL)
            .map(|seen| &seen.entry)
    }

    fn ranked(&self, shares: &Shares, now: UnixMillis) -> Vec<(Rank, &Waiting)> {
        let mut ranked: Vec<_> = self
            .fresh()
            .map(|entry| (entry.rank(shares, self.waited_ms(entry, now)), entry))
            .collect();
        ranked.sort_by(|(one, _), (other, _)| one.cmp(other));
        ranked
    }

    // Those that wait for the memory of some worker and matter enough for others to
    // make room, in the order in which they get it.
    pub(crate) fn short_of_memory(&self, now: UnixMillis) -> Vec<&Waiting> {
        self.ranked(&self.shares, now)
            .into_iter()
            .map(|(_, entry)| entry)
            .filter(|entry| {
                entry.purpose.class != Class::Spare
                    && entry.refusal.workers.iter().any(|worker| {
                        matches!(
                            worker.rejection,
                            Rejection::Capacity {
                                resource: Resource::Memory
                            }
                        )
                    })
            })
            .take(LOOK_AHEAD)
            .collect()
    }

    // Gives those ahead of `entry` the room that they would take now, so that
    // `entry` gets only what they leave or can't use.
    pub(crate) fn reserve_ahead(
        &self,
        entry: &Waiting,
        shares: &Shares,
        inputs: &mut Inputs<'_>,
        now: UnixMillis,
    ) {
        let own = entry.rank(shares, self.waited_ms(entry, now));
        let storage = inputs.storage_node.take();
        let siblings = inputs.siblings.take();
        let mut refused: Vec<&Waiting> = Vec::new();
        for (_, ahead) in self
            .ranked(shares, now)
            .into_iter()
            .take_while(|(rank, _)| *rank < own)
            .filter(|(_, ahead)| ahead.request != entry.request)
            .take(LOOK_AHEAD)
        {
            if refused.iter().any(|other| other.alike(ahead)) {
                continue;
            }

            inputs.storage_node = ahead.storage_node;
            match placement::score(inputs, &ahead.request()) {
                Ok(choice) => inputs.residents.push(Resident {
                    id: None,
                    worker: choice.node,
                    project: ahead.project,
                    workload: ahead.workload,
                    budget: None,
                    demand: Demand {
                        gpu_kind: choice.gpu,
                        ..ahead.demand.clone()
                    },
                    granted_mib: 0,
                    standing: Standing::Held,
                }),
                Err(_) => refused.push(ahead),
            }
        }

        inputs.storage_node = storage;
        inputs.siblings = siblings;
    }

    // How many requests need the room of a sandbox that could take another
    // call: those of projects with less of the cluster, and those that waited
    // long.
    fn wanting(&self, instance: &Instance, path: &[ProjectId], now: UnixMillis) -> usize {
        let share = self.shares.of(path);
        self.fresh()
            .filter(|entry| {
                let fairer = entry.project != instance.project
                    && self.shares.of(&entry.path) < share
                    && entry.demand.priority >= instance.spec.priority;
                entry.purpose.class != Class::Spare
                    && (fairer || self.waited_ms(entry, now) >= LONG_WAIT_MS)
                    && entry.refusal.workers.iter().any(|worker| {
                        worker.node == instance.worker
                            && matches!(
                                worker.rejection,
                                Rejection::Capacity { .. } | Rejection::Held
                            )
                    })
            })
            .count()
    }
}

// What the request starts. A caller that gets its refusal at once, such as a
// fork, has none and doesn't wait.
pub(crate) fn purpose(
    connection: &Connection,
    request: RequestId,
    name: &Name,
    now: UnixMillis,
) -> Result<Option<Purpose>> {
    if let Some(workload) = workloads::get_launched(connection, request)? {
        let (kind, class) = if workload.job.is_some() {
            (Kind::Job, Class::Batch)
        } else if workload.system || short(connection, &workload)? {
            (Kind::Service, Class::Urgent)
        } else {
            (Kind::Service, Class::Batch)
        };
        return Ok(Some(Purpose {
            kind,
            name: workload.name.to_string(),
            class,
        }));
    }

    if let Some(pool) = pools::get_member_pool(connection, request)? {
        let class = if pools::has_waiting_claims(connection, pool)? {
            Class::Urgent
        } else {
            Class::Spare
        };
        return Ok(Some(Purpose {
            kind: Kind::Pool,
            name: pools::name(connection, pool)?,
            class,
        }));
    }

    if let Some((name, class)) = functions::starting(connection, request, now)? {
        return Ok(Some(Purpose {
            kind: Kind::Function,
            name,
            class,
        }));
    }

    Ok(
        records::exists(connection, PENDING_RUN_EXISTS, [request])?.then(|| Purpose {
            kind: Kind::Run,
            name: name.to_string(),
            class: Class::Urgent,
        }),
    )
}

// Whether a service has fewer replicas than it should never go below.
fn short(connection: &Connection, workload: &Workload) -> Result<bool> {
    let least = match autoscale::get(connection, workload.id)? {
        Some(control) => control.policy.min_replicas.max(1),
        None => workload.desired_replicas,
    };
    let mut running = 0;
    for replica in &workload.replicas {
        if let State::Bound { instance } = replica.state
            && failure::unavailable(connection, instances::find(connection, instance)?.worker)?
                .is_none()
        {
            running += 1;
        }
    }
    Ok(running < least)
}

impl ControllerStore {
    // The requests that wait for each kind of GPU that they ask for.
    pub fn gpu_waits(&self, now: UnixMillis) -> BTreeMap<String, GpuWait> {
        let mut waits = BTreeMap::new();
        for (_, entry) in self.waiting.ranked(&self.waiting.shares, now) {
            let Some(gpu) = &entry.demand.resources.gpu else {
                continue;
            };
            let wait = waits.entry(gpu.wanted()).or_insert(GpuWait {
                requests: 0,
                since: entry.since,
            });
            wait.requests += 1;
            wait.since = wait.since.min(entry.since);
        }
        waits
    }

    // What waits for room, in the order in which it gets some.
    pub fn pending(&self, now: UnixMillis) -> Result<Vec<Pending>> {
        let mut pending = Vec::new();
        for (index, (_, entry)) in self
            .waiting
            .ranked(&self.waiting.shares, now)
            .into_iter()
            .enumerate()
        {
            let visible = match self.scope {
                Scope::All => true,
                Scope::Project(project) => entry.project == project,
                Scope::Subtree(root) => projects::within(&self.connection, entry.project, root)?,
            };
            if visible {
                pending.push(Pending {
                    position: index + 1,
                    request_id: entry.request,
                    project: entry.project,
                    kind: entry.purpose.kind,
                    name: entry.purpose.name.clone(),
                    class: entry.purpose.class,
                    priority: entry.demand.priority,
                    since: entry.since,
                    blocked: Blocked::from(&entry.refusal),
                });
            }
        }
        Ok(pending)
    }

    // Whether a sandbox that could take another call should stop instead,
    // because more requests need its room than `stopping` sandboxes leave.
    pub(crate) fn gives_way(
        &self,
        instance: &Instance,
        stopping: usize,
        now: UnixMillis,
    ) -> Result<bool> {
        let path = projects::path_ids(&self.connection, instance.project)?;
        Ok(self.waiting.wanting(instance, &path, now) > stopping)
    }
}
