use std::collections::{BTreeMap, BTreeSet};

use capsid_authority::Transaction;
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
        workloads::{self, claims, scaling},
    },
    scope::Scope,
};

// How long a worker stays held for an instance that preempted others there;
// long enough for its victims to drain and stop.
const HOLD_MS: u64 = 5 * 60 * 1000;

const HOLDS: &str = "SELECT record FROM placement_holds WHERE expires_at > ?1";

const HOLDING: &str = "
    SELECT EXISTS(SELECT 1 FROM placement_holds WHERE request = ?1 AND expires_at > ?2)";

const INSERT_HOLD: &str = "
    INSERT OR REPLACE INTO placement_holds (request, node, expires_at, record)
    VALUES (?1, ?2, ?3, ?4)";

const RELEASE: &str = "DELETE FROM placement_holds WHERE request = ?1 OR expires_at <= ?2";

const WORKLOAD_ID: &str = "SELECT id FROM workloads WHERE project = ?1 AND name = ?2";

// Room on a worker kept for the instance that preempted others there, so that
// no other placement takes it while the victims stop.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Hold {
    request: RequestId,
    node: NodeId,
    project: ProjectId,
    demand: Demand,
    victims: Vec<InstanceId>,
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
    pub(crate) choice: std::result::Result<NodeId, Refusal>,
    pub(crate) preemption: Option<Preemption>,
}

// What one placement is for, besides the spec.
struct Subject<'a> {
    project: ProjectId,
    request: Option<RequestId>,
    workload: Option<WorkloadId>,
    restarting: Option<InstanceId>,
    rules: &'a Rules,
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
    let (inputs, tolerate, avoid) = prepare(connection, &subject, &spec.mounts, candidates)?;
    let placing = Request {
        demand: &demand,
        workload: subject.workload,
        restarting: None,
        rules: subject.rules,
        tolerate: &tolerate,
        avoid: &avoid,
    };
    let refusal = match placement::score(&inputs, &placing) {
        Ok(worker) => return Ok(Placed::Worker(worker)),
        Err(refusal) => refusal,
    };
    let now = UnixMillis::now();
    let preemption = if records::exists(connection, HOLDING, params![request, now])? {
        None
    } else {
        let mut inputs = inputs;
        spare(connection, project, &mut inputs)?;
        placement::preempt(&inputs, &placing)
    };
    Ok(Placed::Refused {
        refusal,
        preemption,
    })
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
    connection: &Transaction<'_>,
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
        victims: preemption.victims.clone(),
        expires_at: now.after(HOLD_MS),
    };
    connection.execute(RELEASE, params![request, now])?;
    connection.execute(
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
        let mut instance = find_instance(connection, victim)?;
        match workloads::owner(connection, victim)? {
            Some(mut workload) => {
                let Some(index) = workload
                    .replicas
                    .iter()
                    .position(|replica| replica.state == State::Bound { instance: victim })
                else {
                    continue;
                };
                scaling::retire(
                    connection,
                    &mut workload.replicas[index],
                    workload.update.drain_timeout_ms,
                )?;
                scaling::add_replica(connection, &mut workload, RequestId::new(), None)?;
                workloads::update_workload(connection, &workload, now)?;
            }
            None => {
                // A preempted instance stays stopped until someone starts it.
                instance.restart.phase = Phase::Suspended;
                update_instance(connection, &instance)?;
                request_in_transaction(
                    connection,
                    None,
                    victim,
                    RequestId::new(),
                    OperationKind::Stop,
                    Origin::Rollout,
                )?;
            }
        }

        events::preempted(connection, &instance, reason.clone(), now)?;
    }
    Ok(())
}

// Gives up the worker held for `request`, which now has its instance.
pub(crate) fn release(connection: &Connection, request: RequestId) -> Result<()> {
    connection.execute(RELEASE, params![request, UnixMillis::now()])?;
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
    let (mut inputs, tolerate, avoid) = prepare(connection, &subject, &spec.mounts, candidates)?;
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
    let request = Request {
        demand: &demand,
        workload: Some(workload),
        restarting: None,
        rules: subject.rules,
        tolerate: &tolerate,
        avoid: &avoid,
    };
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
    let (inputs, tolerate, avoid) =
        prepare(connection, &subject, &instance.spec.mounts, candidates)?;
    let demand = Demand::from(&instance.spec);
    let request = Request {
        demand: &demand,
        workload: subject.workload,
        restarting: subject.restarting,
        rules: subject.rules,
        tolerate: &tolerate,
        avoid: &avoid,
    };
    placement::score(&inputs, &request).map_err(StoreError::unplaced)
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
    let (mut inputs, tolerate, avoid) =
        prepare(connection, &subject, mounts, candidates.iter().copied())?;
    spare(connection, project, &mut inputs)?;
    let request = Request {
        demand,
        workload: Some(workload),
        restarting: None,
        rules,
        tolerate: &tolerate,
        avoid: &avoid,
    };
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

fn retire(inputs: &mut Inputs<'_>, instance: Option<InstanceId>) {
    if let Some(instance) = instance {
        inputs
            .residents
            .retain(|resident| resident.id != Some(instance));
    }
}

// The inputs for one placement, with the taints the instance tolerates and
// the workloads it avoids.
fn prepare<'a>(
    connection: &Connection,
    subject: &Subject<'_>,
    mounts: &[VolumeMount],
    candidates: impl IntoIterator<Item = &'a Candidate>,
) -> Result<(Inputs<'a>, Labels, Vec<WorkloadId>)> {
    let inputs = gather(connection, subject, mounts, candidates)?;
    let tolerate = policy::tolerations(connection, subject.project)?.under(&subject.rules.tolerate);
    let mut avoid = Vec::with_capacity(subject.rules.avoid.len());
    for name in &subject.rules.avoid {
        let id: Option<WorkloadId> = connection
            .query_row(
                WORKLOAD_ID,
                params![subject.project, name.as_str()],
                |row| row.get(0),
            )
            .optional()?;
        avoid.extend(id);
    }
    Ok((inputs, tolerate, avoid))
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
    let mut statement = connection.prepare("SELECT record FROM instances")?;
    let instances = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .map(|record| Ok(serde_json::from_str::<Instance>(&record?)?))
        .collect::<Result<Vec<_>>>()?;
    let mut residents = Vec::new();
    for instance in instances {
        let Some(worker) = instance.worker.filter(|worker| on_candidate(*worker)) else {
            continue;
        };
        if instance.observed == ObservedState::Removed {
            continue;
        }

        residents.push(Resident {
            id: Some(instance.id),
            worker,
            project: instance.project,
            workload: instance.publisher,
            standing: standing(connection, &instance, subject.restarting)?,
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
            demand: hold.demand,
            standing: Standing::Held,
        });
    }
    Ok(Inputs {
        storage_node,
        nodes,
        residents,
        siblings: None,
    })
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
