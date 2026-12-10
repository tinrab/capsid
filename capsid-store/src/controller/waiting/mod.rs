use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet},
    time::{Duration, Instant},
};

use capsid_core::{
    len_u64,
    units::{MINUTE_MS, SECOND_MS},
};
use capsid_database::{Result, records};
use capsid_model::{
    Instance, Name, NodeId, ProjectId, RequestId, WorkloadId,
    cluster::Labels,
    placement::{Blocked, Class, Kind, Pending, Refusal, Rejection, Rules},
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
const FRESH: Duration = Duration::from_secs(10);

// How many of the entries ahead a placement leaves room for.
const LOOK_AHEAD: usize = 64;

// A request that was passed over for this long gets a worker of its own to
// wait for.
pub(crate) const LONG_WAIT_MS: u64 = 5 * MINUTE_MS;

// Each of these raises a request's priority by one.
const AGING_MS: u64 = 30 * SECOND_MS;

// After this long, batch work counts as urgent.
const PATIENCE_MS: u64 = 10 * MINUTE_MS;

const PENDING_RUN: &str =
    "SELECT EXISTS(SELECT 1 FROM run_intents WHERE request = ?1 AND name IS NOT NULL)";

// What a request would start, and how much it matters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Purpose {
    pub(crate) kind: Kind,

    pub(crate) name: String,

    pub(crate) class: Class,
}

// A request that found no room.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub(crate) request: RequestId,
    pub(crate) project: ProjectId,
    pub(crate) purpose: Purpose,
    pub(crate) demand: Demand,
    pub(crate) rules: Rules,
    pub(crate) tolerate: Labels,
    pub(crate) avoid: Vec<WorkloadId>,
    pub(crate) workload: Option<WorkloadId>,
    pub(crate) storage_node: Option<NodeId>,
    // The workers its project and its target allow.
    pub(crate) nodes: BTreeSet<NodeId>,
    pub(crate) since: UnixMillis,
    pub(crate) refusal: Refusal,
}

// Lower goes first: the class, the priority with its age, the share of the
// cluster that the project has, and the time it came.
type Rank = (Class, Reverse<u64>, u64, UnixMillis, RequestId);

impl Entry {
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
            shares.of(self.project),
            self.since,
            self.request,
        )
    }

    pub(crate) fn request(&self) -> Request<'_> {
        Request {
            demand: &self.demand,
            workload: self.workload,
            restarting: None,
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
    }
}

// The part of the cluster that each project uses, in thousandths: of its CPUs,
// its memory, or its GPUs, whichever is largest.
#[derive(Debug, Clone, Default)]
pub(crate) struct Shares(BTreeMap<ProjectId, u64>);

impl Shares {
    pub(crate) fn of_inputs(inputs: &Inputs<'_>) -> Self {
        const WHOLE: u64 = 1000;
        let (mut vcpus, mut memory_mib, mut gpus) = (0_u64, 0_u64, 0_u64);
        for node in &inputs.nodes {
            let capacity = &node.candidate.report.capacity;
            vcpus += capacity.vcpus;
            memory_mib += capacity.memory_total_mib;
            gpus += len_u64(capacity.gpus.len());
        }

        let mut used: BTreeMap<ProjectId, (u64, u64, u64)> = BTreeMap::new();
        for resident in &inputs.residents {
            if matches!(resident.standing, Standing::Fixed | Standing::Displaceable) {
                let resources = &resident.demand.resources;
                let used = used.entry(resident.project).or_default();
                used.0 += u64::from(resources.vcpus);
                used.1 += u64::from(resources.memory_mib);
                used.2 += u64::from(resources.gpu_count());
            }
        }
        Self(
            used.into_iter()
                .map(|(project, (cpus, memory, devices))| {
                    let share = (cpus * WHOLE / vcpus.max(1))
                        .max(memory * WHOLE / memory_mib.max(1))
                        .max(devices * WHOLE / gpus.max(1));
                    (project, share)
                })
                .collect(),
        )
    }

    fn of(&self, project: ProjectId) -> u64 {
        self.0.get(&project).copied().unwrap_or_default()
    }
}

struct Seen {
    entry: Entry,
    at: Instant,
}

// An entry that got its place.
struct Served {
    entry: Entry,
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

    pub(crate) fn refused(&mut self, entry: Entry, shares: Shares) {
        self.entries.retain(|_, seen| seen.at.elapsed() < FRESH);
        self.shares = shares;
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
    pub(crate) fn waited_ms(&self, entry: &Entry, now: UnixMillis) -> u64 {
        let since = self
            .served
            .iter()
            .filter(|served| served.entry.stands_for(entry))
            .map(|served| served.at)
            .fold(entry.since, Ord::max);
        now.as_ms().saturating_sub(since.as_ms())
    }

    fn fresh(&self) -> impl Iterator<Item = &Entry> {
        self.entries
            .values()
            .filter(|seen| seen.at.elapsed() < FRESH)
            .map(|seen| &seen.entry)
    }

    fn ranked(&self, shares: &Shares, now: UnixMillis) -> Vec<(Rank, &Entry)> {
        let mut ranked: Vec<_> = self
            .fresh()
            .map(|entry| (entry.rank(shares, self.waited_ms(entry, now)), entry))
            .collect();
        ranked.sort_by_key(|(rank, _)| *rank);
        ranked
    }

    // Gives those ahead of `entry` the room that they would take now, so that
    // `entry` gets only what they leave or can't use.
    pub(crate) fn reserve_ahead(
        &self,
        entry: &Entry,
        shares: &Shares,
        inputs: &mut Inputs<'_>,
        now: UnixMillis,
    ) {
        let own = entry.rank(shares, self.waited_ms(entry, now));
        let storage = inputs.storage_node.take();
        let siblings = inputs.siblings.take();
        let mut refused: Vec<&Entry> = Vec::new();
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
    fn wanting(&self, instance: &Instance, now: UnixMillis) -> usize {
        let share = self.shares.of(instance.project);
        self.fresh()
            .filter(|entry| {
                let fairer = entry.project != instance.project
                    && self.shares.of(entry.project) < share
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

    #[cfg(test)]
    pub(crate) fn age(&mut self, request: RequestId, by_ms: u64) {
        if let Some(seen) = self.entries.get_mut(&request) {
            seen.entry.since = seen.entry.since.before(by_ms);
        }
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
    if let Some(workload) = workloads::launched(connection, request)? {
        let (kind, class) = if workload.job.is_some() {
            (Kind::Job, Class::Batch)
        } else if workload.system || short(connection, &workload)? {
            (Kind::Service, Class::Urgent)
        } else {
            (Kind::Service, Class::Batch)
        };
        return Ok(Some(Purpose {
            kind,
            name: workload.name.clone(),
            class,
        }));
    }

    if let Some(pool) = pools::member_pool(connection, request)? {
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

    if let Some((name, queued)) = functions::starting(connection, request, now)? {
        return Ok(Some(Purpose {
            kind: Kind::Function,
            name,
            class: if queued { Class::Batch } else { Class::Spare },
        }));
    }

    Ok(
        records::exists(connection, PENDING_RUN, [request])?.then(|| Purpose {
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
                    request: entry.request,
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
    pub(crate) fn gives_way(&self, instance: &Instance, stopping: usize, now: UnixMillis) -> bool {
        self.waiting.wanting(instance, now) > stopping
    }
}

#[cfg(test)]
mod tests;
