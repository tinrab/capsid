use std::time::{Duration, Instant};

use capsid_authority::Changed;
use capsid_cluster_protocol::sessions::{Availability, Node};
use capsid_cluster_registry::placement::{placement_candidates, worker_inventory};
use capsid_controller::Context;
use capsid_error::Result;
use capsid_fault as fault;
use capsid_host::StateRoot;
use capsid_model::{
    DesiredState, Instance, ReplicaId, WorkloadId,
    autoscale::{self, Control, ExecutionLifecycle, Mode, Progress, Source, Status, queue},
    cluster::Role,
    kind::Owned,
    placement::Blocked,
    publication::Publication,
    workload::{
        AcquisitionState, Inspection, Lifecycle, Replica, ReplicaInspection, RetirementPhase,
        Revision, State, Workload,
    },
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, WorkerPresence};

use crate::{
    private_calls,
    publishers::{self, publishes},
    sources::{self, Launched},
    updates,
};

// How long one pass may take, so that requests get their turn between passes
// however many replicas have a step to make.
const PASS_TIMEOUT: Duration = Duration::from_millis(250);

pub fn inspect(
    root: &StateRoot,
    store: &ControllerStore,
    workload: Workload,
) -> Result<Inspection> {
    let revision = store.find_workload_revision(workload.revision)?;
    let replicas = workload
        .replicas
        .iter()
        .map(|replica| inspect_replica(store, replica))
        .collect::<Result<Vec<_>, _>>()?;
    let only = match (workload.job_replica(), replicas.as_slice()) {
        (Some(current), _) => replicas
            .iter()
            .find(|inspected| inspected.replica.id == current.id),
        (None, [only]) => Some(only),
        (None, _) => None,
    };
    let (instance, candidate, acquisition) = only.map_or((None, None, None), |inspected| {
        (
            inspected.instance.clone(),
            inspected.candidate.clone(),
            inspected.acquisition.clone(),
        )
    });
    let publication = if publishes(&revision) && workload.state != Lifecycle::Removed {
        Some(publishers::inspect(root, store, workload.id)?)
    } else {
        None
    };
    let autoscale = store
        .get_autoscale(workload.id)?
        .map(|control| inspect_autoscale(store, &workload, control))
        .transpose()?;
    let disruption = store.workload_allowance(&workload)?;
    Ok(Inspection {
        owner: store.get_owner(Owned::Workload(workload.id))?,
        autoscale,
        disruption,
        source: store.find_revision_source(workload.revision)?,
        replicas,
        job: workload
            .job
            .map(|id| store.find_job_run(workload.id, id))
            .transpose()?,
        job_submission: None,
        submission: None,
        candidate,
        workload,
        revision,
        acquisition,
        instance,
        publication,
    })
}

fn inspect_replica(
    store: &ControllerStore,
    replica: &Replica,
) -> capsid_database::Result<ReplicaInspection> {
    let instance = store
        .get_creation(replica.run_request)?
        .map(|creation| creation.instance);
    let candidate = replica
        .rollout
        .as_ref()
        .map(|rollout| {
            store
                .get_creation(rollout.selection.run_request)
                .map(|creation| creation.map(|value| value.instance))
        })
        .transpose()?
        .flatten();
    let updating = replica.active_rollout();
    let selected_revision = updating.map_or(replica.revision, |rollout| rollout.selection.revision);
    let acquisition = if candidate.is_none() && updating.is_some() || instance.is_none() {
        let source = store.find_revision_source(selected_revision)?;
        (source.state != AcquisitionState::Deferred).then_some(source)
    } else {
        None
    };
    Ok(ReplicaInspection {
        replica: replica.clone(),
        source: store.find_revision_source(replica.revision)?,
        instance,
        candidate,
        acquisition,
    })
}

fn inspect_autoscale(
    store: &ControllerStore,
    workload: &Workload,
    control: Control,
) -> Result<autoscale::Inspection> {
    let status = store.commits().loads().status(workload.id);
    let (queue, queue_lifecycle, http_lifecycle) = match control.policy.source {
        Source::Queue { .. } => {
            let queue = store.find_autoscale_queue(workload.id)?;
            let instances = store.list_workload_instances(workload.id)?;
            let lifecycle =
                queue_lifecycle(&control, status.as_ref(), &queue, workload, &instances);
            (Some(queue), Some(lifecycle), None)
        }
        Source::Http { .. } => {
            let instances = store.list_workload_instances(workload.id)?;
            let lifecycle = execution_lifecycle(&control, status.as_ref(), workload, &instances);
            (None, None, Some(lifecycle))
        }
        Source::Connections { .. } => (None, None, None),
    };
    Ok(autoscale::Inspection {
        control,
        status,
        queue,
        queue_lifecycle,
        http_lifecycle,
    })
}

pub(crate) fn queue_lifecycle(
    control: &Control,
    status: Option<&Status>,
    queue: &queue::State,
    workload: &Workload,
    instances: &[Instance],
) -> ExecutionLifecycle {
    if let Some(lifecycle) = settled_lifecycle(control, workload) {
        return lifecycle;
    }

    if let Some(operation) = &queue.retirement {
        match operation.phase {
            queue::Phase::Quiescing { .. } | queue::Phase::Idle => {
                return ExecutionLifecycle::Quiescing;
            }
            queue::Phase::Cancelling { .. } => return ExecutionLifecycle::Cancelling,
            queue::Phase::Retiring { .. } => return ExecutionLifecycle::Retiring,
            queue::Phase::Cancelled | queue::Phase::Completed => {}
        }
    }
    execution_lifecycle(control, status, workload, instances)
}

// What removal or a pause decides before any replica is looked at.
fn settled_lifecycle(control: &Control, workload: &Workload) -> Option<ExecutionLifecycle> {
    match workload.state {
        Lifecycle::Removed => Some(ExecutionLifecycle::Removed),
        Lifecycle::Deleting => Some(ExecutionLifecycle::Removing),
        Lifecycle::Active if matches!(control.mode, Mode::Paused { .. }) => {
            Some(ExecutionLifecycle::Paused)
        }
        Lifecycle::Active => None,
    }
}

fn execution_lifecycle(
    control: &Control,
    status: Option<&Status>,
    workload: &Workload,
    instances: &[Instance],
) -> ExecutionLifecycle {
    if let Some(lifecycle) = settled_lifecycle(control, workload) {
        return lifecycle;
    }

    if workload
        .replicas
        .iter()
        .any(|replica| matches!(replica.state, State::Retiring { .. }))
    {
        return ExecutionLifecycle::Draining;
    }

    if workload.desired_replicas == 0 {
        return if instances.is_empty()
            && workload
                .replicas
                .iter()
                .all(|replica| replica.state == State::Removed)
        {
            ExecutionLifecycle::Asleep
        } else {
            ExecutionLifecycle::Retiring
        };
    }

    if workload.replicas.iter().any(|replica| {
        replica.revision == workload.revision
            && instances.iter().any(|instance| {
                replica.state
                    == (State::Bound {
                        instance: instance.id,
                    })
                    && instance.serves_traffic()
            })
    }) {
        return ExecutionLifecycle::Running;
    }

    let blocked = workload
        .replicas
        .iter()
        .find_map(|replica| {
            replica
                .blocked
                .as_ref()
                .map(|blocked| blocked.reason.clone())
        })
        .or_else(|| match &status?.progress {
            Progress::Blocked { reason } => Some(reason.clone()),
            _ => None,
        });
    ExecutionLifecycle::Waking { blocked }
}

fn worker_presence(node: &Node) -> Option<WorkerPresence> {
    (node.role == Role::Worker).then(|| WorkerPresence {
        node: node.id,
        online: node.availability == Availability::Online,
        reported: node.report.is_some(),
        leaving_ms: node.report.as_ref().and_then(|report| report.leaving_ms),
    })
}

// Compares the workers that are online with the last look.
pub fn observe_workers(context: &mut Context<'_>) -> Result<()> {
    if let Some((epoch, nodes)) = worker_inventory(context.root, context.store)? {
        let workers: Vec<_> = nodes.iter().filter_map(worker_presence).collect();
        context.store.observe_leaving(&workers, context.wall)?;
        context
            .store
            .observe_worker_availability(epoch, capsid_host::boot_time()?.ms, &workers)?;
        for node in &nodes {
            if node.role == Role::Worker
                && node.availability == Availability::Online
                && let Some(report) = &node.report
            {
                context
                    .store
                    .observe_gpus(node.id, &report.capacity.gpus, context.wall)?;
            }
        }
    }
    Ok(())
}

// Where a pass that ran out of time stopped, and the next one goes on.
#[derive(Default)]
pub struct Turn {
    next: Option<(WorkloadId, Option<ReplicaId>)>,
}

pub fn poll(context: &mut Context<'_>, due: &Changed<WorkloadId>, turn: &mut Turn) -> Result<()> {
    let started = Instant::now();
    let mut workloads = context.store.dispatch_workloads(due)?;
    let mut first = if let Some((workload, replica)) = turn.next.take()
        && let Some(position) = workloads.iter().position(|w| w.id == workload)
    {
        workloads.rotate_left(position);
        replica
    } else {
        None
    };

    let mut moving = Changed::default();
    let mut workloads = workloads.into_iter();
    for workload in workloads.by_ref() {
        let mut stopped = None;
        let advanced = advance(context, &workload, first.take(), started).map(|at| stopped = at);
        context
            .failures
            .isolate("workload", workload.id, advanced)?;
        if let Some(replica) = stopped {
            turn.next = Some((workload.id, Some(replica)));
            moving.add(workload.id);
            break;
        }

        if in_transition(&context.store.find_workload(workload.id)?) {
            moving.add(workload.id);
        }

        if started.elapsed() >= PASS_TIMEOUT {
            break;
        }
    }

    for workload in workloads {
        turn.next.get_or_insert((workload.id, None));
        moving.add(workload.id);
    }

    context.store.commits().workloads_changed(moving);
    Ok(())
}

// Whether the next step waits for something that no commit announces, such as
// a publisher that lets go of its last connection.
fn in_transition(workload: &Workload) -> bool {
    workload.state == Lifecycle::Deleting
        || workload.replicas.iter().any(|replica| {
            matches!(
                replica.state,
                State::Retiring { .. } | State::Deleting { .. }
            ) || replica.active_rollout().is_some()
        })
}

// Returns the replica to go on with when the pass ran out of time.
fn advance(
    context: &mut Context<'_>,
    workload: &Workload,
    first: Option<ReplicaId>,
    started: Instant,
) -> Result<Option<ReplicaId>> {
    if workload.system {
        reconcile_system(context, workload)?;
    }

    context
        .store
        .reconcile_workload(workload.id, context.wall)?;
    let workload = context.store.find_workload(workload.id)?;
    let count = workload.replicas.len();
    let start = first
        .and_then(|id| workload.replicas.iter().position(|r| r.id == id))
        .unwrap_or(0);
    for (done, replica) in workload
        .replicas
        .iter()
        .cycle()
        .skip(start)
        .take(count)
        .enumerate()
    {
        // At least one replica gets its step in every pass.
        if done > 0 && started.elapsed() >= PASS_TIMEOUT {
            return Ok(Some(replica.id));
        }

        let polled = poll_replica(context, &workload, replica);
        context.failures.isolate("replica", replica.id, polled)?;
    }

    finish_removal(context, workload.id)?;
    Ok(None)
}

// Follows the workers a system workload covers; without a cluster there are
// none to follow yet.
pub fn reconcile_system(context: &mut Context<'_>, workload: &Workload) -> Result<()> {
    let candidates = match placement_candidates(context.root, context.store) {
        Ok(candidates) => candidates,
        Err(error) if error.is_busy() => return Ok(()),
        Err(error) => return Err(error),
    };
    context
        .store
        .reconcile_system(workload.id, &candidates, context.wall)?;
    Ok(())
}

fn finish_removal(context: &mut Context<'_>, id: WorkloadId) -> Result<()> {
    let current = context.store.find_workload(id)?;
    if current.state != Lifecycle::Deleting
        || current
            .replicas
            .iter()
            .any(|replica| replica.state != State::Removed)
    {
        return Ok(());
    }

    let revision = context.store.find_workload_revision(current.revision)?;
    if !publishes(&revision) || publishers::stopped(context.root, context.store, current.id)? {
        context
            .store
            .finish_workload_removal(current.id, context.wall)?;
    }
    Ok(())
}

fn poll_replica(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    if workload.state == Lifecycle::Active
        && matches!(replica.state, State::Bound { .. })
        && let Some(rollout) = replica.active_rollout()
    {
        return updates::poll(context, workload, replica, rollout);
    }

    match &replica.state {
        State::Pending if workload.state == Lifecycle::Active => {
            launch_pending(context, workload, replica)
        }
        State::Retiring { .. } => retire(context, workload, replica),
        State::Deleting { .. } => {
            if fault::blocked(context.root, "workload_deleting", replica.run_request)? {
                return Ok(());
            }

            if remove_launches(context, replica)?
                && !fault::blocked(context.root, "workload_removed", replica.run_request)?
            {
                context.store.observe_replica(
                    workload.id,
                    replica.id,
                    &replica.state,
                    State::Removed,
                    context.wall,
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn remove_launches(context: &mut Context<'_>, replica: &Replica) -> Result<bool> {
    let mut done = true;
    for launch in replica.retirement_launches() {
        done &= updates::remove_launch(context, launch.run, launch.stop, launch.remove)?;
    }
    Ok(done)
}

fn launch_blocker(
    context: &Context<'_>,
    workload: &Workload,
    replica: &Replica,
    revision: &Revision,
) -> Result<Option<String>> {
    if !context.store.group_launch_admitted(workload.id)? {
        return Ok(Some(
            "waiting for job-group admission or cancellation".to_owned(),
        ));
    }

    let leaving: Vec<&Replica> = workload
        .replicas
        .iter()
        .filter(|other| {
            other.id != replica.id
                && matches!(other.state, State::Retiring { .. } | State::Deleting { .. })
        })
        .collect();
    if revision.spec.launch.has_exclusive_storage() && !leaving.is_empty() {
        return Ok(Some(
            "waiting for exclusive-volume replica cleanup".to_owned(),
        ));
    }

    // A stateful replica's volumes are its ordinal's; the replica that held
    // them stops first.
    if revision.spec.stateful() && leaving.iter().any(|other| other.ordinal == replica.ordinal) {
        return Ok(Some(format!(
            "waiting for the replica that held ordinal {} to stop",
            replica.ordinal
        )));
    }

    if revision.spec.ordered()
        && let Some(previous) = replica.ordinal.checked_sub(1)
        && !ordinal_ready(context.store, workload, previous)?
    {
        return Ok(Some(format!(
            "waiting for replica {previous} to become ready"
        )));
    }

    if publishes(revision) && !publishers::inspect(context.root, context.store, workload.id)?.bound
    {
        return Ok(Some(
            "waiting for a bound publisher with the required routing capabilities".to_owned(),
        ));
    }
    Ok(None)
}

// Whether the replica with `ordinal` runs and is ready.
fn ordinal_ready(store: &ControllerStore, workload: &Workload, ordinal: u16) -> Result<bool> {
    for replica in &workload.replicas {
        if replica.ordinal == ordinal
            && let State::Bound { instance } = replica.state
        {
            return Ok(store.find_instance(instance)?.serves_traffic());
        }
    }
    Ok(false)
}

fn launch_pending(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    let revision = context.store.find_workload_revision(replica.revision)?;
    if let Some(reason) = launch_blocker(context, workload, replica, &revision)? {
        context.store.block_replica(
            workload.id,
            replica.id,
            Some(Blocked::new(&reason, None)),
            context.wall,
        )?;
        return Ok(());
    }

    if fault::blocked(context.root, "workload_accepted", replica.run_request)? {
        return Ok(());
    }

    let launched = sources::launch(context, workload, &revision, replica, replica.run_request);
    let state = match launched {
        Ok(Launched::Created(creation)) => {
            if fault::blocked(context.root, "workload_created", replica.run_request)? {
                return Ok(());
            }
            State::Bound {
                instance: creation.instance.id,
            }
        }
        Ok(Launched::Waiting(reason)) => {
            let blocked = reason.map(|reason| Blocked::new(&reason, None));
            context
                .store
                .block_replica(workload.id, replica.id, blocked, context.wall)?;
            return Ok(());
        }
        Err(error) if error.is_infrastructure() => return Err(error),
        // Autoscaling and job groups hold here at the project's quota.
        Err(error) if error.is_temporary_refusal() => {
            context.store.block_replica(
                workload.id,
                replica.id,
                Some(error.blocked()),
                context.wall,
            )?;
            return Ok(());
        }
        Err(error) => State::Failed {
            reason: reason::of(&error),
        },
    };
    context
        .store
        .observe_replica(workload.id, replica.id, &replica.state, state, context.wall)?;
    Ok(())
}

// Withdraws a replica from its publisher, leaves it until its deadline while
// somebody still uses it, and then removes what it launched.
fn retire(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    let State::Retiring {
        drain_timeout_ms,
        phase,
        stop,
        remove,
    } = &replica.state
    else {
        return Ok(());
    };
    if fault::blocked(context.root, "scale_withdrawing", replica.run_request)? {
        return Ok(());
    }

    let mut instances = Vec::new();
    for launch in replica.retirement_launches() {
        let creation = context.store.get_creation(launch.run)?;
        instances.extend(creation.map(|creation| creation.instance));
    }

    let revision = context.store.find_workload_revision(replica.revision)?;
    let publication = if publishes(&revision) {
        let ids: Vec<_> = instances.iter().map(|instance| instance.id).collect();
        let Some(publication) =
            publishers::withdrawn(context.root, context.store, workload.id, &ids)?
        else {
            return Ok(());
        };
        Some(publication)
    } else {
        None
    };
    let RetirementPhase::Draining { deadline_at } = phase else {
        let deadline_at = context.wall.after(*drain_timeout_ms);
        let draining = State::Retiring {
            stop: *stop,
            remove: *remove,
            drain_timeout_ms: *drain_timeout_ms,
            phase: RetirementPhase::Draining { deadline_at },
        };
        context.store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            draining,
            context.wall,
        )?;
        return Ok(());
    };
    if fault::blocked(context.root, "scale_draining", replica.run_request)? {
        return Ok(());
    }

    if !deadline_at.reached_by(context.wall)
        && in_use(context.store, &instances, publication.as_ref())?
    {
        return Ok(());
    }

    if remove_launches(context, replica)?
        && !fault::blocked(context.root, "scale_removed", replica.run_request)?
    {
        context.store.observe_replica(
            workload.id,
            replica.id,
            &replica.state,
            State::Removed,
            context.wall,
        )?;
    }
    Ok(())
}

// Whether a connection, a private call, or a durable shard keeps one of the
// instances. A script host hands its shards to another before it stops.
fn in_use(
    store: &ControllerStore,
    instances: &[Instance],
    publication: Option<&Publication>,
) -> Result<bool> {
    for instance in instances {
        let connected = publication
            .and_then(|publication| publication.connections.get(&instance.attempt))
            .is_some_and(|count| *count > 0);
        let held = instance.desired == DesiredState::Running
            && (!private_calls::finished(store, instance)
                || store.instance_owns_durable_shards(instance.id)?);
        if connected || held {
            return Ok(true);
        }
    }
    Ok(false)
}
