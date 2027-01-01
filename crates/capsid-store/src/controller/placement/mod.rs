mod capacity;

use std::collections::{BTreeMap, BTreeSet, btree_map};

pub(crate) use capacity::committed;
use capsid_core::units::MINUTE_MS;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, InstanceSpec, NodeId, OperationKind, ProjectId, RequestId,
    VolumeMount, WorkloadId,
    cluster::Labels,
    event::Detail,
    failure::Retirement,
    placement::{Class, Kind, Refusal, Rules},
    restart::{Origin, Phase},
    time::UnixMillis,
    volume,
    workload::{Lifecycle, State, UpdateStrategy, Workload},
};
use capsid_placement::{
    self as placement, Candidate, Choice, Demand, Inputs, Node, Preemption, Request, Resident,
    Standing,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::controller::{
    checkpoints,
    dispatch::terminated,
    drain, events, failure, functions,
    instances::{self, request_in_transaction, update_instance},
    job_groups, leaving, management, pools,
    projects::{path_ids, policy, within},
    volumes::{self},
    waiting::{self, LONG_WAIT_MS, Purpose, Queue, Shares, Waiting},
    workloads::{self, budget, scaling},
};

// How long a worker stays held for an instance that preempted others there;
// long enough for its victims to drain and stop.
const HOLD_MS: u64 = 5 * MINUTE_MS;

const LIST_HOLDS: &str = "SELECT record FROM placement_holds WHERE expires_at > ?1";

const HOLD_EXISTS: &str = "
    SELECT EXISTS(SELECT 1 FROM placement_holds WHERE request = ?1 AND expires_at > ?2)";

const PUT_HOLD: &str = "
    INSERT OR REPLACE INTO placement_holds (request, node, expires_at, record)
    VALUES (?1, ?2, ?3, ?4)";

const DELETE_HOLDS: &str = "DELETE FROM placement_holds WHERE request = ?1 OR expires_at <= ?2";

const WORKLOAD_ID_BY_NAME: &str = "SELECT id FROM workloads WHERE project = ?1 AND name = ?2";

const LIST_LIVE_INSTANCES: &str = "SELECT record FROM instances WHERE state <> 'removed'";

const LIST_WORKER_IMAGES: &str = "SELECT DISTINCT node, image FROM instances";

const LIST_WORKER_DATASETS: &str = "
    SELECT DISTINCT i.node, json_extract(d.value, '$.pinned.content.manifest')
    FROM instances i, json_each(i.record, '$.spec.datasets') d
    WHERE json_extract(d.value, '$.pinned.content.manifest') IS NOT NULL";

// Room on a worker kept for an instance that preempted others there, or that
// waited long, so that no other placement takes it while instances stop.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    request: RequestId,

    node: NodeId,

    project: ProjectId,

    demand: Demand,

    expires_at: UnixMillis,
}

// The outcome of scheduling a new instance: its worker, or why none takes it
// and the instances whose stop would make room.
pub(crate) enum Placed<T = Choice> {
    Worker(T),
    Refused(Box<Refused>),
}

pub(crate) struct Refused {
    pub(crate) entry: Option<Waiting>,

    pub(crate) shares: Shares,

    pub(crate) refusal: Refusal,

    pub(crate) preemption: Option<Preemption>,

    // A worker to keep free for the instance, which waited long.
    pub(crate) reservation: Option<Choice>,
}

// Where a plan puts one replica, or why it cannot, with the instances it
// would preempt to make room.
pub(crate) struct Planned {
    pub(crate) choice: Result<Choice, Refusal>,

    pub(crate) preemption: Option<Preemption>,
}

// What one placement is for, besides the instance's demand.
struct Subject<'a> {
    project: ProjectId,

    request: Option<RequestId>,

    workload: Option<WorkloadId>,

    restarting: Option<InstanceId>,

    rules: &'a Rules,

    now: UnixMillis,
}

// The inputs for one placement, with the taints the instance tolerates and
// the workloads it avoids.
struct Prepared<'a> {
    inputs: Inputs<'a>,

    tolerate: Labels,

    avoid: Vec<WorkloadId>,

    demand: Demand,
}

impl<'s> Subject<'s> {
    fn again(instance: &'s Instance, now: UnixMillis) -> Self {
        Self {
            project: instance.project,
            request: None,
            workload: instance.publisher,
            restarting: Some(instance.id),
            rules: &instance.spec.placement,
            now,
        }
    }

    fn prepare<'a>(
        &self,
        connection: &Connection,
        demand: Demand,
        mounts: &[VolumeMount],
        candidates: impl IntoIterator<Item = &'a Candidate>,
    ) -> Result<Prepared<'a>> {
        let inputs = gather(connection, self, mounts, candidates)?;
        let tolerate = policy::tolerations(connection, self.project)?.under(&self.rules.tolerate);
        let mut avoid = Vec::with_capacity(self.rules.avoid.len());
        for name in &self.rules.avoid {
            let id: Option<WorkloadId> = records::value(
                connection,
                WORKLOAD_ID_BY_NAME,
                params![self.project, name.as_str()],
            )?;
            avoid.extend(id);
        }

        let gpu_kinds =
            policy::gpu_kinds(connection, self.project, &demand.resources, self.restarting)?;
        Ok(Prepared {
            inputs,
            tolerate,
            avoid,
            demand: Demand {
                gpu_kinds,
                ..demand
            },
        })
    }

    fn request<'r>(
        &'r self,
        demand: &'r Demand,
        tolerate: &'r Labels,
        avoid: &'r [WorkloadId],
    ) -> Request<'r> {
        Request {
            demand,
            workload: self.workload,
            restarting: self.restarting,
            rules: self.rules,
            tolerate,
            avoid,
            nodes: None,
            yields: false,
        }
    }
}

// A node takes new execution or storage only while it is neither draining,
// going down, nor lost.
pub(crate) fn admit_node(connection: &Connection, node: NodeId) -> Result<()> {
    drain::admit(connection, node)?;
    leaving::admit(connection, node)?;
    failure::admit(connection, node)
}

// Why an admission refuses, if it does. A failure to read the records is no
// refusal.
pub(crate) fn refusal<T>(admission: Result<T>) -> Result<Option<StoreError>> {
    match admission {
        Ok(_) => Ok(None),
        Err(error) if error.is_infrastructure() => Err(error),
        Err(error) => Ok(Some(error)),
    }
}

// Whether an admission accepts.
pub(crate) fn admitted<T>(admission: Result<T>) -> Result<bool> {
    Ok(refusal(admission)?.is_none())
}

// Why a node gives up what it runs, if it does: it went away, its host goes
// down, or it drains.
pub(crate) fn departure(connection: &Connection, node: NodeId) -> Result<Option<Retirement>> {
    if let Some(loss) = failure::unavailable(connection, node)? {
        return Ok(Some(loss));
    }

    if let Some(worker) = leaving::get(connection, node)? {
        return Ok(Some(Retirement {
            node,
            incident: worker.incident,
        }));
    }

    Ok(drain::draining(connection, node)?.map(|drain| Retirement {
        node,
        incident: drain.request_id,
    }))
}

pub(crate) fn leaving(connection: &Connection, node: NodeId) -> Result<bool> {
    Ok(departure(connection, node)?.is_some())
}

// A new instance that needs a worker.
pub(crate) struct Incoming<'a> {
    pub(crate) project: ProjectId,

    pub(crate) request: RequestId,

    pub(crate) spec: &'a InstanceSpec,

    // Whether it waits in line for room though nothing else keeps its place.
    pub(crate) queued: bool,
}

// The worker among `allowed` for a new instance, with room left for what goes
// before it. A refusal for lack of room names the instances of a lower priority
// whose stop would make it, unless the request already holds a worker.
pub(crate) fn select(
    connection: &Connection,
    queue: &Queue,
    incoming: Incoming<'_>,
    allowed: BTreeSet<NodeId>,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<Placed> {
    let Incoming {
        project,
        request,
        spec,
        queued,
    } = incoming;
    let subject = Subject {
        project,
        request: Some(request),
        workload: workloads::publisher(connection, request)?,
        restarting: None,
        rules: &spec.placement,
        now,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
        demand,
    } = subject.prepare(connection, Demand::from(spec), &spec.mounts, candidates)?;
    let pool = pools::get_member_pool(connection, request)?;
    if let Some(pool) = pool {
        inputs.siblings = Some(pools::count_by_worker(connection, pool)?);
    }

    let purpose = waiting::purpose(connection, request, &spec.name, now)?;
    let waits = queued || purpose.is_some();
    let mut entry = Waiting {
        request,
        project,
        path: path_ids(connection, project)?,
        purpose: purpose.unwrap_or_else(|| Purpose {
            kind: Kind::Run,
            name: spec.name.to_string(),
            class: Class::Urgent,
        }),
        demand,
        rules: spec.placement.clone(),
        tolerate,
        avoid,
        workload: subject.workload,
        storage_node: inputs.storage_node,
        waking: None,
        nodes: allowed,
        since: queue.since(request).unwrap_or(now),
        refusal: Refusal::new(Vec::new()),
    };
    let shares = Shares::of_inputs(connection, &inputs)?;
    let holds = records::exists(connection, HOLD_EXISTS, params![request, now])?;
    // A worker that is kept for this request is its own.
    if !holds {
        queue.reserve_ahead(&entry, &shares, &mut inputs, now);
    }

    let placing = entry.request();
    let refusal = match placement::score(&inputs, &placing) {
        Ok(choice) => return Ok(Placed::Worker(choice)),
        Err(refusal) => refusal,
    };
    let (mut preemption, mut reservation) = (None, None);
    if !holds {
        spare(connection, project, &mut inputs)?;
        preemption = placement::preempt(&inputs, &placing);
        if preemption.is_none()
            && waits
            && entry.purpose.class != Class::Spare
            && queue.waited_ms(&entry, now) >= LONG_WAIT_MS
        {
            reservation = placement::reserve(&inputs, &placing, &ending(connection, &inputs)?);
        }
    }

    entry.refusal = refusal.clone();
    Ok(Placed::Refused(Box::new(Refused {
        entry: waits.then_some(entry),
        shares,
        refusal,
        preemption,
        reservation,
    })))
}

// The residents that leave on their own: jobs, the sandboxes of functions and
// pools, those with a lifetime, and what stops already.
fn ending(connection: &Connection, inputs: &Inputs<'_>) -> Result<BTreeSet<InstanceId>> {
    let mut ending = BTreeSet::new();
    for id in inputs.residents.iter().filter_map(|resident| resident.id) {
        let instance = instances::find(connection, id)?;
        if instance.desired != DesiredState::Running
            || instance.spec.lifetime_ms.is_some()
            || workloads::get_owner(connection, id)?.is_some_and(|workload| workload.job.is_some())
            || functions::owning_runner(connection, id)?.is_some()
            || pools::get_owning_member(connection, id)?.is_some()
        {
            ending.insert(id);
        }
    }
    Ok(ending)
}

// The worker `select` picks for an instance of the default project, with a
// refusal as the error it becomes.
#[cfg(test)]
pub(crate) fn select_worker(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: &[Candidate],
) -> Result<NodeId> {
    let incoming = Incoming {
        project: ProjectId::DEFAULT,
        request,
        spec,
        queued: false,
    };
    match select(
        connection,
        &Queue::default(),
        incoming,
        candidates.iter().map(|candidate| candidate.node).collect(),
        candidates,
        UnixMillis::now(),
    )? {
        Placed::Worker(choice) => Ok(choice.node),
        Placed::Refused(refused) => Err(StoreError::unplaced(refused.refusal)),
    }
}

// Keeps from preemption the residents that are neither in `project`'s
// subtree nor preemptible.
fn spare(connection: &Connection, project: ProjectId, inputs: &mut Inputs<'_>) -> Result<()> {
    for resident in &mut inputs.residents {
        if resident.standing == Standing::Displaceable
            && !resident.demand.preemptible
            && !within(connection, resident.project, project)?
        {
            resident.standing = Standing::Fixed;
        }
    }
    Ok(())
}

// Keeps room on `node` for `request`.
pub(crate) fn hold(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: &InstanceSpec,
    choice: &Choice,
    now: UnixMillis,
) -> Result<()> {
    let hold = Hold {
        request,
        node: choice.node,
        project,
        demand: Demand {
            gpu_kind: choice.gpu.clone(),
            ..Demand::from(spec)
        },
        expires_at: now.after(HOLD_MS),
    };
    records::execute(connection, DELETE_HOLDS, params![request, now])?;
    records::execute(
        connection,
        PUT_HOLD,
        params![request, hold.node, hold.expires_at, records::encode(&hold)?],
    )?;
    Ok(())
}

// Holds the worker for `request` and stops the victims: a service replica
// retires and its workload starts another, and any other instance stops.
pub(crate) fn preempt(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: &InstanceSpec,
    preemption: &Preemption,
    now: UnixMillis,
) -> Result<()> {
    hold(connection, project, request, spec, &preemption.choice, now)?;
    let reason = format!(
        "preempted for {} of priority {}",
        spec.name,
        spec.priority.get()
    );
    for &victim in &preemption.victims {
        displace(connection, victim, &reason, now)?;
    }
    Ok(())
}

// Stops an instance whose place is needed or no longer good. Its owner starts
// another one; one without an owner stays stopped.
pub(crate) fn displace(
    connection: &Connection,
    victim: InstanceId,
    reason: &str,
    now: UnixMillis,
) -> Result<()> {
    let mut instance = instances::find(connection, victim)?;
    if let Some(member) = pools::get_waiting_member(connection, victim)? {
        // The pool removes it, and its next member finds this worker held.
        pools::retire(connection, &member)?;
    } else if let Some(runner) = functions::idle(connection, victim)? {
        functions::retire(connection, &runner)?;
    } else if let Some(mut workload) = workloads::get_owner(connection, victim)? {
        let Some(index) = workload
            .replicas
            .iter()
            .position(|replica| replica.state == State::Bound { instance: victim })
        else {
            return Ok(());
        };
        scaling::retire(
            connection,
            &mut workload.replicas[index],
            workload.update.drain_timeout_ms,
            now,
        )?;
        scaling::add_replica(connection, &mut workload, RequestId::new(), None)?;
        workloads::update_workload(connection, &workload, now)?;
    } else {
        // A preempted instance stays stopped until someone starts it.
        instance.restart.phase = Phase::Suspended;
        update_instance(connection, &instance, now)?;
        request_in_transaction(
            connection,
            None,
            victim,
            RequestId::new(),
            OperationKind::Stop,
            Origin::Rollout,
            now,
        )?;
    }

    events::noted(
        connection,
        &instance,
        Detail::Reason {
            reason: reason.to_owned(),
        },
        now,
    )
}

// Gives up the worker held for `request`, which now has its instance.
pub(crate) fn release(connection: &Connection, request: RequestId, now: UnixMillis) -> Result<()> {
    records::execute(connection, DELETE_HOLDS, params![request, now])?;
    Ok(())
}

// The volumes to make where a new instance will run.
pub(crate) struct NewVolumes {
    pub size_mib: u64,

    // For a stateful replica: its workload, with the replicas on each worker
    // counted by the volumes they own there.
    pub siblings: Option<(WorkloadId, BTreeMap<NodeId, usize>)>,
}

// The worker for an instance whose own volumes do not exist yet; they count
// against its disk.
pub(crate) fn select_with_volumes<'a>(
    connection: &Connection,
    project: ProjectId,
    volumes: NewVolumes,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    now: UnixMillis,
) -> Result<NodeId> {
    let (workload, siblings) = volumes.siblings.unzip();
    let subject = Subject {
        project,
        request: None,
        workload,
        restarting: None,
        rules: &spec.placement,
        now,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
        mut demand,
    } = subject.prepare(connection, Demand::from(spec), &spec.mounts, candidates)?;
    inputs.siblings = siblings;
    demand.volumes_mib = volumes.size_mib;
    let request = subject.request(&demand, &tolerate, &avoid);
    placement::score(&inputs, &request)
        .map(|choice| choice.node)
        .map_err(StoreError::unplaced)
}

// What the wake of a sandbox needs at once beyond the memory it reserves.
fn filled_mib(connection: &Connection, instance: &Instance) -> Result<u64> {
    if instance.spec.resources.memory_reserve_mib.is_none() {
        return Ok(0);
    }

    let Some(sleep) = &instance.sleep else {
        return Ok(0);
    };
    let used = checkpoints::find(connection, sleep.checkpoint)?
        .manifest
        .and_then(|manifest| manifest.sealed)
        .map_or(0, |sealed| sealed.used_memory_bytes);
    Ok(instance.spec.resources.filled_memory_mib(used))
}

// The worker a restart runs on: the instance's own, or, when that worker was
// declared lost, any other that has room under the rules it was placed with.
// An instance with volumes recovers through a move instead, which restores
// them from backups.
pub(crate) fn admit_restart(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<Choice> {
    let lost = failure::lost(connection, instance.worker)?;
    if lost && !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "the instance's worker was lost with its volumes; move it to restore them from backups",
        ));
    }

    let candidates = candidates
        .iter()
        .filter(|candidate| lost || candidate.node == instance.worker);
    let subject = Subject::again(instance, now);
    let prepared = subject.prepare(
        connection,
        Demand {
            filled_mib: filled_mib(connection, instance)?,
            ..Demand::from(&instance.spec)
        },
        &instance.spec.mounts,
        candidates,
    )?;
    let request = subject.request(&prepared.demand, &prepared.tolerate, &prepared.avoid);
    placement::score(&prepared.inputs, &request).map_err(StoreError::unplaced)
}

// Who a sleeping sandbox wakes for.
pub(crate) struct Waking {
    pub(crate) request: RequestId,

    pub(crate) class: Class,

    pub(crate) since: UnixMillis,

    // What the sandboxes on its worker lack already.
    pub(crate) missing_mib: u64,
}

// What a sleeping sandbox waits for if it can't wake on its own worker now.
pub(crate) fn admit_wake(
    connection: &Connection,
    instance: &Instance,
    waking: Waking,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<Option<Waiting>> {
    let subject = Subject::again(instance, now);
    let demand = Demand {
        filled_mib: filled_mib(connection, instance)?.saturating_add(waking.missing_mib),
        ..Demand::from(&instance.spec)
    };
    let own = candidates
        .iter()
        .filter(|candidate| candidate.node == instance.worker);
    let Prepared {
        inputs,
        tolerate,
        avoid,
        demand,
    } = subject.prepare(connection, demand, &instance.spec.mounts, own)?;
    let request = subject.request(&demand, &tolerate, &avoid);
    let Err(refusal) = placement::score(&inputs, &request) else {
        return Ok(None);
    };
    Ok(Some(Waiting {
        request: waking.request,
        project: instance.project,
        path: path_ids(connection, instance.project)?,
        purpose: Purpose {
            kind: Kind::Wake,
            name: instance.spec.name.to_string(),
            class: waking.class,
        },
        demand,
        rules: instance.spec.placement.clone(),
        tolerate,
        avoid,
        workload: instance.publisher,
        storage_node: inputs.storage_node,
        waking: Some(instance.id),
        nodes: BTreeSet::from([instance.worker]),
        since: waking.since,
        refusal,
    }))
}

// The state of `candidates` for all who wait.
pub(crate) fn survey<'a>(
    connection: &Connection,
    candidates: impl IntoIterator<Item = &'a Candidate>,
    now: UnixMillis,
) -> Result<Inputs<'a>> {
    let subject = Subject {
        project: ProjectId::DEFAULT,
        request: None,
        workload: None,
        restarting: None,
        rules: &Rules::default(),
        now,
    };
    gather(connection, &subject, &[], candidates)
}

// The worker among `candidates`, none of them its own, that an instance moves
// to with copies of its volumes, whatever worker it is pinned to. One that stays
// asleep there needs only disk, and one that runs has `held_mib` beyond what it
// reserves.
pub(crate) fn admit_move(
    connection: &Connection,
    instance: &Instance,
    held_mib: u64,
    volumes_mib: u64,
    awake: bool,
    candidates: &[Candidate],
    now: UnixMillis,
) -> Result<NodeId> {
    let allowed = policy::placement(connection, instance.project, candidates, None)?;
    let mut demand = Demand {
        volumes_mib,
        dormant: !awake,
        filled_mib: filled_mib(connection, instance)?.max(held_mib),
        ..Demand::from(&instance.spec)
    };
    if !awake {
        demand.resources.vcpus = 0;
        demand.resources.gpu = None;
    }

    let rules = Rules {
        node: None,
        ..instance.spec.placement.clone()
    };
    let subject = Subject {
        rules: &rules,
        ..Subject::again(instance, now)
    };
    let prepared = subject.prepare(connection, demand, &[], allowed)?;
    let request = Request {
        restarting: None,
        ..subject.request(&prepared.demand, &prepared.tolerate, &prepared.avoid)
    };
    placement::score(&prepared.inputs, &request)
        .map(|choice| choice.node)
        .map_err(StoreError::unplaced)
}

// The replicas of a workload that a plan launches.
pub(crate) struct Launches<'a> {
    pub(crate) workload: &'a Workload,

    pub(crate) demand: &'a Demand,

    pub(crate) rules: &'a Rules,

    pub(crate) mounts: &'a [VolumeMount],

    // One for each launch, in the scheduler's order: the instance the new
    // replica replaces, if there is one.
    pub(crate) replacing: &'a [Option<InstanceId>],
}

// Where each launch would go, each counting the ones placed before it, with the
// instances a refused one would preempt. A replaced instance frees its place
// before the launch if the workload's update stops it first, and after it
// otherwise.
pub(crate) fn preview(
    connection: &Connection,
    launches: &Launches<'_>,
    candidates: &[&Candidate],
    now: UnixMillis,
) -> Result<Vec<Planned>> {
    let Launches {
        workload,
        demand,
        rules,
        mounts,
        replacing,
    } = *launches;
    let project = workload.project;
    let stop_first = workload.update.strategy == UpdateStrategy::StopBeforeStart;
    let subject = Subject {
        project,
        request: None,
        workload: Some(workload.id),
        restarting: None,
        rules,
        now,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
        demand,
    } = subject.prepare(
        connection,
        demand.clone(),
        mounts,
        candidates.iter().copied(),
    )?;
    spare(connection, project, &mut inputs)?;
    let request = subject.request(&demand, &tolerate, &avoid);
    let mut placed = Vec::with_capacity(replacing.len());
    for &old in replacing {
        if stop_first {
            retire(&mut inputs, old);
        }

        let choice = placement::score(&inputs, &request);
        let preemption = match &choice {
            Ok(_) => None,
            Err(_) => placement::preempt(&inputs, &request),
        };
        if let Some(preemption) = &preemption {
            for &victim in &preemption.victims {
                spend(&mut inputs, victim);
                retire(&mut inputs, Some(victim));
            }
        }

        let taken = choice
            .as_ref()
            .ok()
            .or_else(|| preemption.as_ref().map(|preemption| &preemption.choice));
        if let Some(taken) = taken {
            inputs.residents.push(Resident {
                id: None,
                worker: taken.node,
                project,
                workload: Some(workload.id),
                budget: None,
                demand: Demand {
                    gpu_kind: taken.gpu.clone(),
                    ..demand.clone()
                },
                granted_mib: 0,
                standing: Standing::Fixed,
            });
        }

        if !stop_first {
            retire(&mut inputs, old);
        }

        placed.push(Planned { choice, preemption });
    }
    Ok(placed)
}

// Takes one disruption from the budget of the workload `victim` belongs to.
fn spend(inputs: &mut Inputs<'_>, victim: InstanceId) {
    let budget = inputs
        .residents
        .iter()
        .find(|resident| resident.id == Some(victim))
        .and_then(|resident| resident.budget);
    if let Some(spare) = budget.and_then(|workload| inputs.spare.get_mut(&workload)) {
        *spare = spare.saturating_sub(1);
    }
}

fn retire(inputs: &mut Inputs<'_>, instance: Option<InstanceId>) {
    if let Some(instance) = instance {
        inputs
            .residents
            .retain(|resident| resident.id != Some(instance));
    }
}

fn gather<'a>(
    connection: &Connection,
    subject: &Subject<'_>,
    mounts: &[VolumeMount],
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<Inputs<'a>> {
    let storage_node = storage_node(connection, mounts)?;
    let nodes = candidates
        .into_iter()
        .map(|candidate| {
            let unavailable = leaving(connection, candidate.node)?;
            Ok(Node {
                candidate,
                unavailable,
                reserved: capacity::set_aside(connection, candidate.node, &candidate.report)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let on_candidate = |worker: NodeId| nodes.iter().any(|node| node.candidate.node == worker);
    let instances: Vec<Instance> = records::list(connection, LIST_LIVE_INSTANCES, [])?;
    let mut residents = Vec::new();
    let mut spare = BTreeMap::new();
    for instance in instances {
        let worker = instance.worker;
        if !on_candidate(worker) {
            continue;
        }

        let standing = standing(connection, &instance, subject.restarting)?;
        let budget = if standing == Standing::Displaceable {
            budgeted(connection, &instance, &mut spare)?
        } else {
            None
        };
        residents.push(Resident {
            id: Some(instance.id),
            worker,
            project: instance.project,
            workload: instance.publisher,
            budget,
            standing,
            demand: Demand {
                gpu_kind: instance.gpu_kind.clone(),
                ..Demand::from(&instance.spec)
            },
            granted_mib: 0,
        });
    }

    // Removed instances count here: their images are likely still there.
    let mut images: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for (worker, image) in records::rows(connection, LIST_WORKER_IMAGES, [], |row| {
        Ok((row.get::<_, NodeId>(0)?, row.get(1)?))
    })? {
        images.entry(worker).or_default().insert(image);
    }

    let mut datasets: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for (worker, manifest) in records::rows(connection, LIST_WORKER_DATASETS, [], |row| {
        Ok((row.get::<_, NodeId>(0)?, row.get(1)?))
    })? {
        datasets.entry(worker).or_default().insert(manifest);
    }

    let holds: Vec<Hold> = records::list(connection, LIST_HOLDS, [subject.now])?;
    for hold in holds {
        if Some(hold.request) == subject.request || !on_candidate(hold.node) {
            continue;
        }

        residents.push(Resident {
            id: None,
            worker: hold.node,
            project: hold.project,
            workload: None,
            budget: None,
            demand: hold.demand,
            granted_mib: 0,
            standing: Standing::Held,
        });
    }
    Ok(Inputs {
        storage_node,
        nodes,
        residents,
        siblings: None,
        spare,
        images,
        datasets,
    })
}

// The workload whose disruption budget stopping `instance` would spend, with
// what that budget spares recorded in `spare`. Stopping a replica that is not
// ready spends nothing.
fn budgeted(
    connection: &Connection,
    instance: &Instance,
    spare: &mut BTreeMap<WorkloadId, u16>,
) -> Result<Option<WorkloadId>> {
    if !budget::instance_ready(connection, instance)? {
        return Ok(None);
    }

    let Some(workload) = workloads::get_owner(connection, instance.id)? else {
        return Ok(None);
    };
    if let btree_map::Entry::Vacant(entry) = spare.entry(workload.id) {
        let Some(allowance) = budget::allowance(connection, &workload)? else {
            return Ok(None);
        };
        entry.insert(allowance.spare());
    }
    Ok(Some(workload.id))
}

// Whether the instance stays as it is until someone starts it again. Its
// worker keeps its disk, and checks for room again when it starts.
pub(crate) fn ended(connection: &Connection, instance: &Instance) -> Result<bool> {
    let restarts = instance.desired == DesiredState::Running
        && matches!(
            instance.restart.phase,
            Phase::Watching { .. } | Phase::Backoff { .. }
        );
    Ok(instance.observed.ended() && !restarts && terminated(connection, instance)?)
}

// Whether an instance counts against its worker and whether preemption may
// stop it: a running service replica, or an instance marked preemptible,
// that keeps no volume and no management operation on it.
fn standing(
    connection: &Connection,
    instance: &Instance,
    restarting: Option<InstanceId>,
) -> Result<Standing> {
    if Some(instance.id) != restarting
        && (job_groups::dormant(connection, instance)? || ended(connection, instance)?)
    {
        return Ok(Standing::Dormant);
    }

    if instance.desired == DesiredState::Running {
        if pools::get_waiting_member(connection, instance.id)?.is_some() {
            return Ok(Standing::Yielding);
        }

        if let Some(runner) = functions::idle(connection, instance.id)? {
            return Ok(if functions::warm(connection, &runner)? {
                Standing::Displaceable
            } else {
                Standing::Yielding
            });
        }
    }

    if instance.desired != DesiredState::Running
        || instance.spec.has_exclusive_storage()
        || management::busy(connection, instance.id)?
    {
        return Ok(Standing::Fixed);
    }

    // A replica that already retires is on its way out.
    let displaceable = match workloads::get_owner(connection, instance.id)? {
        Some(workload) => {
            workload.job.is_none()
                && !workload.system
                && workload.state == Lifecycle::Active
                && workload.replicas.iter().any(|replica| {
                    replica.state
                        == State::Bound {
                            instance: instance.id,
                        }
                })
        }
        None => instance.spec.preemptible,
    };
    Ok(if displaceable {
        Standing::Displaceable
    } else {
        Standing::Fixed
    })
}

fn storage_node(connection: &Connection, mounts: &[VolumeMount]) -> Result<Option<NodeId>> {
    let mut storage_node = None;
    for mount in mounts {
        let volume = volumes::find(connection, mount.volume)?;
        if volume.state != volume::State::Ready {
            return Err(StoreError::conflict(
                "placement requires ready volume storage",
            ));
        }

        let owner = volume.worker;
        if storage_node.is_some_and(|node| node != owner) {
            return Err(StoreError::conflict(
                "all mounted volumes must be on the same worker",
            ));
        }

        storage_node = Some(owner);
    }
    Ok(storage_node)
}

#[cfg(test)]
mod tests;
