use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use capsid_authority::Transaction;
use capsid_core::units::MINUTE_MS;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, InstanceSpec, NodeId, ObservedState, OperationKind,
    ProjectId, RequestId, VolumeMount, WorkloadId,
    cluster::Labels,
    placement::{Refusal, Rules},
    restart::{Origin, Phase},
    time::UnixMillis,
    volume,
    workload::{Lifecycle, State, Template},
};
use capsid_placement::{
    self as placement, Candidate, Demand, Inputs, Node, Preemption, Request, Resident, Standing,
    node::Report,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, drain, events, failure,
        instances::{find_instance, request_in_transaction, update_instance},
        job_groups, management,
        projects::{policy, within},
        volumes::{self, find_volume},
        workloads::{self, budget, claims, scaling},
    },
    scope::Scope,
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

const LIST_INSTANCES: &str = "SELECT record FROM instances";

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
            let id: Option<WorkloadId> = connection
                .query_row(WORKLOAD_ID, params![self.project, name.as_str()], |row| {
                    row.get(0)
                })
                .optional()?;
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
    let placing = subject.request(&demand, &tolerate, &avoid);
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
    tx: &Transaction<'_>,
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
        let mut instance = find_instance(tx, victim)?;
        match workloads::owner(tx, victim)? {
            Some(mut workload) => {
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
            }
            None => {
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
        }

        events::preempted(tx, &instance, reason.clone(), now)?;
    }
    Ok(())
}

// Gives up the worker held for `request`, which now has its instance.
pub(crate) fn release(connection: &Connection, request: RequestId) -> Result<()> {
    records::execute(connection, RELEASE, params![request, UnixMillis::now()])?;
    Ok(())
}

// The worker for the first start of a stateful replica, before its claims
// have volumes: its volumes count against the worker's disk, and the
// replicas count where their workload's volumes are.
pub(crate) fn select_replica<'a>(
    connection: &Connection,
    project: ProjectId,
    workload: WorkloadId,
    template: &Template,
    spec: &InstanceSpec,
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<NodeId> {
    let subject = Subject {
        project,
        request: None,
        workload: Some(workload),
        restarting: None,
        rules: &spec.placement,
    };
    let Prepared {
        mut inputs,
        tolerate,
        avoid,
    } = subject.prepare(connection, &spec.mounts, candidates)?;
    let mut siblings = BTreeMap::new();
    let mut seen = BTreeSet::new();
    for volume in claims::owned(connection, project, &template.name)? {
        if let (Some(worker), Some(owner)) = (volume.worker, &volume.owner)
            && seen.insert(owner.ordinal)
        {
            *siblings.entry(worker).or_insert(0) += 1;
        }
    }

    inputs.siblings = Some(siblings);
    let mut demand = Demand::from(spec);
    demand.volumes_mib = template.volumes.values().map(|claim| claim.size_mib).sum();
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
    let lost = match instance.worker {
        Some(node) => failure::lost(connection, node)?,
        None => false,
    };
    if lost && !instance.spec.mounts.is_empty() {
        return Err(StoreError::conflict(
            "the instance's worker was lost with its volumes; move it to restore them from backups",
        ));
    }

    let candidates = candidates
        .iter()
        .filter(|candidate| lost || Some(candidate.node) == instance.worker);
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
            .or(preemption.as_ref().map(|preemption| preemption.node));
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
    let mut statement = connection.prepare(LIST_INSTANCES)?;
    let instances = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>>>()?;
    let mut residents = Vec::new();
    let mut spare = BTreeMap::new();
    for instance in instances {
        let Some(worker) = instance.worker.filter(|worker| on_candidate(*worker)) else {
            continue;
        };
        if instance.observed == ObservedState::Removed {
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

// Whether an instance counts against its worker and whether preemption may
// stop it: a running service replica, or an instance marked preemptible,
// that keeps no volume and no management operation on it.
fn standing(
    connection: &Connection,
    instance: &Instance,
    restarting: Option<InstanceId>,
) -> Result<Standing> {
    if Some(instance.id) != restarting && job_groups::dormant(connection, instance)? {
        return Ok(Standing::Dormant);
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
        let volume = find_volume(connection, Scope::All, mount.volume)?;
        if volume.state != volume::State::Ready {
            return Err(StoreError::conflict(
                "placement requires ready volume storage",
            ));
        }

        let owner = volume.worker.ok_or_else(|| {
            StoreError::conflict("controller-local volumes cannot be placed on enrolled workers")
        })?;
        if storage_node.is_some_and(|node| node != owner) {
            return Err(StoreError::conflict(
                "all mounted local volumes must belong to the same worker",
            ));
        }

        storage_node = Some(owner);
    }
    Ok(storage_node)
}

#[cfg(test)]
mod tests;
