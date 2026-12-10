use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use capsid_core::units::MINUTE_MS;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, InstanceSpec, NodeId, ObservedState, OperationKind,
    ProjectId, RequestId, VolumeMount, WorkloadId,
    cluster::Labels,
    event::Detail,
    placement::{Refusal, Rules},
    restart::{Origin, Phase},
    time::UnixMillis,
    volume,
    workload::{Lifecycle, State},
};
use capsid_placement::{
    self as placement, Candidate, Demand, Inputs, Node, Preemption, Request, Resident, Standing,
    node::Report,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::controller::{
    ControllerStore,
    dispatch::terminated,
    drain, events, failure, functions,
    instances::{self, request_in_transaction, update_instance},
    job_groups, management, pools,
    projects::{policy, within},
    volumes::{self},
    workloads::{self, budget, scaling},
};

// How long a worker stays held for an instance that preempted others there;
// long enough for its victims to drain and stop.
const HOLD_MS: u64 = 5 * MINUTE_MS;

const HOLDS: &str = "SELECT record FROM placement_holds WHERE expires_at > ?1";

const HOLDING: &str = "
    SELECT EXISTS(SELECT 1 FROM placement_holds WHERE request = ?1 AND expires_at > ?2)";

const INSERT_HOLD: &str = "
    INSERT OR REPLACE INTO placement_holds (request, node, expires_at, record)
    VALUES (?1, ?2, ?3, ?4)";

const RELEASE: &str = "DELETE FROM placement_holds WHERE request = ?1 OR expires_at <= ?2";

const WORKLOAD_ID: &str = "SELECT id FROM workloads WHERE project = ?1 AND name = ?2";

const LIVE_INSTANCES: &str = "SELECT record FROM instances WHERE state <> 'removed'";

const WORKER_IMAGES: &str = "SELECT DISTINCT worker, image FROM instances";

// Room on a worker kept for the instance that preempted others there, so that
// no other placement takes it while the victims stop.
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
pub(crate) enum Placed<T = NodeId> {
    Worker(T),
    Refused {
        refusal: Refusal,
        preemption: Option<Preemption>,
    },
}

// Where a plan puts one replica, or why it cannot, with the instances it
// would preempt to make room.
pub(crate) struct Planned {
    pub(crate) choice: Result<NodeId, Refusal>,
    pub(crate) preemption: Option<Preemption>,
}

// What one placement is for, besides the instance's demand.
struct Subject<'a> {
    project: ProjectId,
    request: Option<RequestId>,
    workload: Option<WorkloadId>,
    restarting: Option<InstanceId>,
    rules: &'a Rules,
}

// The inputs for one placement, with the taints the instance tolerates and
// the workloads it avoids.
struct Prepared<'a> {
    inputs: Inputs<'a>,
    tolerate: Labels,
    avoid: Vec<WorkloadId>,
}

impl Subject<'_> {
    fn prepare<'a>(
        &self,
        connection: &Connection,
        mounts: &[VolumeMount],
        candidates: impl IntoIterator<Item = &'a Candidate>,
    ) -> Result<Prepared<'a>> {
        let inputs = gather(connection, self, mounts, candidates)?;
        let tolerate = policy::tolerations(connection, self.project)?.under(&self.rules.tolerate);
        let mut avoid = Vec::with_capacity(self.rules.avoid.len());
        for name in &self.rules.avoid {
            let id: Option<WorkloadId> = records::row(
                connection,
                WORKLOAD_ID,
                params![self.project, name.as_str()],
                |row| row.get(0),
            )?;
            avoid.extend(id);
        }
        Ok(Prepared {
            inputs,
            tolerate,
            avoid,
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
            yields: false,
        }
    }
}

impl ControllerStore {
    // Whether a worker meets the hard rules an instance was placed with: it
    // carries the instance's labels and only taints the instance tolerates.
    pub fn admits_rules(&self, instance: &Instance, report: &Report) -> Result<bool> {
        let Some(scheduling) = &report.scheduling else {
            return Ok(false);
        };
        let rules = &instance.spec.placement;
        let tolerate =
            policy::tolerations(&self.connection, instance.project)?.under(&rules.tolerate);
        Ok(scheduling.labels.contains(&rules.labels) && tolerate.contains(&scheduling.taints))
    }
}

// A node takes new execution or storage only while it is neither draining nor
// lost.
pub(crate) fn admit_node(connection: &Connection, node: NodeId) -> Result<()> {
    drain::admit(connection, node)?;
    failure::admit(connection, node)
}

// Whether a node gives up what it runs: it drains, or went away.
pub(crate) fn leaving(connection: &Connection, node: NodeId) -> Result<bool> {
    Ok(drain::draining(connection, node)?.is_some()
        || failure::unavailable(connection, node)?.is_some())
}

// The worker for a new instance. A refusal for lack of room names the
// instances of a lower priority whose stop would make it, unless the
// request already holds a worker for an earlier preemption.
pub(crate) fn select<'a>(
    connection: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<Placed> {
    let subject = Subject {
        project,
        request: Some(request),
        workload: workloads::publisher(connection, request)?,
        restarting: None,
        rules: &spec.placement,
    };
    let demand = Demand::from(spec);
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
    } = subject.prepare(connection, &spec.mounts, candidates)?;
    let mut placing = subject.request(&demand, &tolerate, &avoid);
    if let Some(pool) = pools::member_pool(connection, request)? {
        inputs.siblings = Some(pools::by_worker(connection, pool)?);
        placing.yields = true;
    }

    let refusal = match placement::score(&inputs, &placing) {
        Ok(worker) => return Ok(Placed::Worker(worker)),
        Err(refusal) => refusal,
    };
    let held = records::exists(connection, HOLDING, params![request, UnixMillis::now()])?;
    let preemption = if held {
        None
    } else {
        spare(connection, project, &mut inputs)?;
        placement::preempt(&inputs, &placing)
    };
    Ok(Placed::Refused {
        refusal,
        preemption,
    })
}

// The worker `select` picks for an instance of the default project, with a
// refusal as the error it becomes.
#[cfg(test)]
pub(crate) fn select_worker<'a>(
    connection: &Connection,
    request: RequestId,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId> {
    match select(connection, ProjectId::DEFAULT, request, spec, candidates)? {
        Placed::Worker(worker) => Ok(worker),
        Placed::Refused { refusal, .. } => Err(StoreError::unplaced(refusal)),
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

// Holds the worker for `request` and stops the victims: a service replica
// retires and its workload starts another, and any other instance stops.
pub(crate) fn preempt(
    tx: &Connection,
    project: ProjectId,
    request: RequestId,
    spec: &InstanceSpec,
    preemption: &Preemption,
) -> Result<()> {
    let now = UnixMillis::now();
    let hold = Hold {
        request,
        node: preemption.node,
        project,
        demand: Demand::from(spec),
        expires_at: now.after(HOLD_MS),
    };
    records::execute(tx, RELEASE, params![request, now])?;
    records::execute(
        tx,
        INSERT_HOLD,
        params![
            request,
            preemption.node,
            hold.expires_at,
            records::encode(&hold)?
        ],
    )?;
    let reason = format!(
        "preempted for {} of priority {}",
        spec.name,
        spec.priority.get()
    );
    for &victim in &preemption.victims {
        let mut instance = instances::find(tx, victim)?;
        if let Some(member) = pools::waiting(tx, victim)? {
            // The pool removes it, and its next member finds this worker held.
            pools::retire(tx, &member)?;
        } else if let Some(runner) = functions::idle(tx, victim)? {
            functions::retire(tx, &runner)?;
        } else if let Some(mut workload) = workloads::owner(tx, victim)? {
            let Some(index) = workload
                .replicas
                .iter()
                .position(|replica| replica.state == State::Bound { instance: victim })
            else {
                continue;
            };
            scaling::retire(
                tx,
                &mut workload.replicas[index],
                workload.update.drain_timeout_ms,
            )?;
            scaling::add_replica(tx, &mut workload, RequestId::new(), None)?;
            workloads::update_workload(tx, &workload, now)?;
        } else {
            // A preempted instance stays stopped until someone starts it.
            instance.restart.phase = Phase::Suspended;
            update_instance(tx, &instance)?;
            request_in_transaction(
                tx,
                None,
                victim,
                RequestId::new(),
                OperationKind::Stop,
                Origin::Rollout,
            )?;
        }

        events::noted(
            tx,
            &instance,
            Detail::Reason {
                reason: reason.clone(),
            },
            now,
        )?;
    }
    Ok(())
}

// Gives up the worker held for `request`, which now has its instance.
pub(crate) fn release(connection: &Connection, request: RequestId) -> Result<()> {
    records::execute(connection, RELEASE, params![request, UnixMillis::now()])?;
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
) -> Result<NodeId> {
    let (workload, siblings) = volumes.siblings.unzip();
    let subject = Subject {
        project,
        request: None,
        workload,
        restarting: None,
        rules: &spec.placement,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
    } = subject.prepare(connection, &spec.mounts, candidates)?;
    inputs.siblings = siblings;
    let mut demand = Demand::from(spec);
    demand.volumes_mib = volumes.size_mib;
    let request = subject.request(&demand, &tolerate, &avoid);
    placement::score(&inputs, &request).map_err(StoreError::unplaced)
}

// The worker a restart runs on: the instance's own, or, when that worker was
// declared lost, any other that has room under the rules it was placed with.
// An instance with volumes recovers through a move instead, which restores
// them from backups.
pub(crate) fn admit_restart(
    connection: &Connection,
    instance: &Instance,
    candidates: &[Candidate],
) -> Result<NodeId> {
    let lost = failure::lost(connection, instance.worker)?;
    if lost && !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "the instance's worker was lost with its volumes; move it to restore them from backups",
        ));
    }

    let candidates = candidates
        .iter()
        .filter(|candidate| lost || candidate.node == instance.worker);
    let subject = Subject {
        project: instance.project,
        request: None,
        workload: instance.publisher,
        restarting: Some(instance.id),
        rules: &instance.spec.placement,
    };
    let prepared = subject.prepare(connection, &instance.spec.mounts, candidates)?;
    let demand = Demand::from(&instance.spec);
    let request = subject.request(&demand, &prepared.tolerate, &prepared.avoid);
    placement::score(&prepared.inputs, &request).map_err(StoreError::unplaced)
}

// Where each new replica of a workload would go, in the order the scheduler
// launches them, each counting the ones placed before it, with the instances
// a refused one would preempt. A replica that replaces `Some(instance)` frees
// it before its launch when `stop_first`, as a stop-before-start update does,
// and after it otherwise.
#[expect(clippy::too_many_arguments, reason = "one plan input each")]
pub(crate) fn preview(
    connection: &Connection,
    project: ProjectId,
    workload: WorkloadId,
    demand: &Demand,
    rules: &Rules,
    mounts: &[VolumeMount],
    candidates: &[&Candidate],
    replacing: &[Option<InstanceId>],
    stop_first: bool,
) -> Result<Vec<Planned>> {
    let subject = Subject {
        project,
        request: None,
        workload: Some(workload),
        restarting: None,
        rules,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
    } = subject.prepare(connection, mounts, candidates.iter().copied())?;
    spare(connection, project, &mut inputs)?;
    let request = subject.request(demand, &tolerate, &avoid);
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

        let worker = choice
            .as_ref()
            .ok()
            .copied()
            .or_else(|| preemption.as_ref().map(|preemption| preemption.node));
        if let Some(worker) = worker {
            inputs.residents.push(Resident {
                id: None,
                worker,
                project,
                workload: Some(workload),
                budget: None,
                demand: demand.clone(),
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
            let unavailable = failure::unavailable(connection, candidate.node)?.is_some()
                || drain::draining(connection, candidate.node)?.is_some();
            let management =
                management::reservations(connection, candidate.node, &candidate.report)?;
            let volumes = volumes::reservations(connection, candidate.node)?;
            Ok(Node {
                candidate,
                unavailable,
                reserved: management + volumes,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let on_candidate = |worker: NodeId| nodes.iter().any(|node| node.candidate.node == worker);
    let instances: Vec<Instance> = records::list(connection, LIVE_INSTANCES, [])?;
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
            demand: Demand::from(&instance.spec),
        });
    }

    // Removed instances count here: their images are likely still there.
    let mut images: BTreeMap<_, BTreeSet<_>> = BTreeMap::new();
    for (worker, image) in records::rows(connection, WORKER_IMAGES, [], |row| {
        Ok((row.get::<_, NodeId>(0)?, row.get(1)?))
    })? {
        images.entry(worker).or_default().insert(image);
    }

    let holds: Vec<Hold> = records::list(connection, HOLDS, [UnixMillis::now()])?;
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

    let Some(workload) = workloads::owner(connection, instance.id)? else {
        return Ok(None);
    };
    if let Entry::Vacant(entry) = spare.entry(workload.id) {
        let Some(allowance) = budget::allowance(connection, &workload)? else {
            return Ok(None);
        };
        entry.insert(allowance.spare());
    }
    Ok(Some(workload.id))
}

// Whether the instance stays as it is until someone starts it again. Its
// worker keeps its disk, and checks for room again when it starts.
fn ended(connection: &Connection, instance: &Instance) -> Result<bool> {
    let stopped = matches!(
        instance.observed,
        ObservedState::Stopped { .. } | ObservedState::Failed { .. }
    );
    let restarts = instance.desired == DesiredState::Running
        && matches!(
            instance.restart.phase,
            Phase::Watching { .. } | Phase::Backoff { .. }
        );
    Ok(stopped && !restarts && terminated(connection, instance)?)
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

    if instance.desired == DesiredState::Running
        && (pools::waiting(connection, instance.id)?.is_some()
            || functions::idle(connection, instance.id)?.is_some())
    {
        return Ok(Standing::Yielding);
    }

    if instance.desired != DesiredState::Running
        || instance.spec.has_exclusive_storage()
        || management::busy(connection, instance.id)?
    {
        return Ok(Standing::Fixed);
    }

    // A replica that already retires is on its way out.
    let displaceable = match workloads::owner(connection, instance.id)? {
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
