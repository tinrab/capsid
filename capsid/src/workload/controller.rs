use std::path::Path;

use capsid_model::{
    Category, DesiredState, Instance, ObservedState, RequestId, WorkloadId,
    autoscale::{self, Control, ExecutionLifecycle, Mode, Progress, Source, queue},
    workload::{
        Inspection, Lifecycle, Replica, ReplicaInspection, RetirementPhase, Revision, State,
        Workload,
    },
};
use capsid_protocol::reason;
use capsid_store::{ControllerStore, StoreError};

use super::{infrastructure, publishers};
use crate::cluster;
use capsid_controller::Context;
use capsid_fault as fault;
use capsid_error::{Error, Result};

pub(crate) fn inspect(
    root: &Path,
    store: &ControllerStore,
    workload: Workload,
) -> Result<Inspection, Error> {
    let revision = store.find_workload_revision(workload.revision)?;
    let replicas = workload
        .replicas
        .iter()
        .map(|replica| inspect_replica(store, replica))
        .collect::<Result<Vec<_>, _>>()?;
    let (instance, candidate, acquisition) = match replicas.as_slice() {
        [replica] => (
            replica.instance.clone(),
            replica.candidate.clone(),
            replica.acquisition.clone(),
        ),
        _ => (None, None, None),
    };
    let publication = if workload.managed_publications()
        && !revision.spec.launch.published_ports.is_empty()
        && workload.state != Lifecycle::Removed
    {
        Some(publishers::inspect(store, root, workload.id)?)
    } else {
        None
    };
    let autoscale = store
        .get_autoscale(workload.id)?
        .map(|control| inspect_autoscale(store, &workload, control))
        .transpose()?;
    Ok(Inspection {
        autoscale,
        source: store.find_revision_source(workload.revision)?,
        replicas,
        job: workload
            .job
            .map(|id| store.find_job_run(&workload.id.to_string(), id))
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
) -> Result<ReplicaInspection, StoreError> {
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
    let selected_revision = replica
        .rollout
        .as_ref()
        .filter(|rollout| !rollout.phase.terminal())
        .map_or(replica.revision, |rollout| rollout.selection.revision);
    let acquisition = if candidate.is_none()
        && replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| !rollout.phase.terminal())
        || instance.is_none()
    {
        let source = store.find_revision_source(selected_revision)?;
        (source.state != capsid_model::workload::AcquisitionState::Deferred).then_some(source)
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
    let queue = if matches!(control.policy.source, Source::Queue { .. }) {
        Some(store.autoscale_queue(workload.id)?)
    } else {
        None
    };
    let lifecycle = queue
        .as_ref()
        .map(|queue| {
            Ok::<_, StoreError>(queue_lifecycle(
                &control,
                queue,
                workload,
                &store.list_workload_instances(workload.id)?,
            ))
        })
        .transpose()?;
    let http_lifecycle = if matches!(control.policy.source, Source::Http { .. }) {
        Some(execution_lifecycle(
            &control,
            workload,
            &store.list_workload_instances(workload.id)?,
        ))
    } else {
        None
    };
    let mut inspection =
        autoscale::Inspection::new(control, queue, &capsid_host::boot_time()?, lifecycle);
    inspection.http_lifecycle = http_lifecycle;
    Ok(inspection)
}

pub(crate) fn queue_lifecycle(
    control: &Control,
    queue: &queue::State,
    workload: &Workload,
    instances: &[Instance],
) -> ExecutionLifecycle {
    match workload.state {
        Lifecycle::Removed => return ExecutionLifecycle::Removed,
        Lifecycle::Deleting => return ExecutionLifecycle::Removing,
        Lifecycle::Active => {}
    }

    if matches!(control.mode, Mode::Paused { .. }) {
        return ExecutionLifecycle::Paused;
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
    execution_lifecycle(control, workload, instances)
}

fn execution_lifecycle(
    control: &Control,
    workload: &Workload,
    instances: &[Instance],
) -> ExecutionLifecycle {
    match workload.state {
        Lifecycle::Removed => return ExecutionLifecycle::Removed,
        Lifecycle::Deleting => return ExecutionLifecycle::Removing,
        Lifecycle::Active => {}
    }

    if matches!(control.mode, Mode::Paused { .. }) {
        return ExecutionLifecycle::Paused;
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
                    && instance.desired == DesiredState::Running
                    && matches!(instance.observed,
                        ObservedState::Running { application_ready, .. }
                        if application_ready || instance.spec.process.readiness.is_none())
            })
    }) {
        return ExecutionLifecycle::Running;
    }

    let blocked = workload
        .replicas
        .iter()
        .find_map(|replica| replica.blocked.clone())
        .or_else(|| match &control.progress {
            Progress::Blocked { reason } => Some(reason.clone()),
            _ => None,
        });
    ExecutionLifecycle::Waking { blocked }
}

pub(crate) fn poll(context: &mut Context<'_>) -> Result<()> {
    if let Some((epoch, nodes)) = capsid_cluster_registry::placement::worker_inventory(context.store, context.root)? {
        let workers: Vec<_> = nodes
            .iter()
            .filter_map(capsid_cluster_protocol::sessions::Node::worker_presence)
            .collect();
        context
            .store
            .observe_worker_availability(epoch, &context.boot, &workers)?;
    }

    for workload in context.store.dispatch_workloads()? {
        if workload.state == Lifecycle::Removed {
            continue;
        }

        context
            .store
            .reconcile_workload(workload.id, context.wall)?;
        let workload = context.store.find_workload(workload.id)?;
        for replica in &workload.replicas {
            poll_replica(context, &workload, replica)?;
        }

        finish_removal(context, workload.id)?;
    }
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
    if publisher_stopped(context.store, context.root, &current, &revision)? {
        context.store.finish_workload_removal(current.id)?;
    }
    Ok(())
}

fn poll_replica(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    if workload.state == Lifecycle::Active
        && matches!(replica.state, State::Bound { .. })
        && let Some(rollout) = &replica.rollout
        && !rollout.phase.terminal()
    {
        return super::updates::poll(context, workload, replica);
    }

    match &replica.state {
        State::Pending if workload.state == Lifecycle::Active => {
            launch_pending(context, workload, replica)
        }
        State::Retiring {
            drain_timeout_ms,
            phase,
            stop,
            remove,
        } => {
            let retirement = Retirement {
                drain_timeout_ms: *drain_timeout_ms,
                stop: *stop,
                remove: *remove,
            };
            retire(context, workload, replica, &retirement, phase)
        }
        State::Deleting { .. } => {
            if fault::run_blocked(context.root, "workload_deleting", replica.run_request)? {
                return Ok(());
            }

            if remove_launches(context, replica)?
                && !fault::run_blocked(context.root, "workload_removed", replica.run_request)?
            {
                context.store.observe_replica(
                    workload.id,
                    replica.id,
                    &replica.state,
                    State::Removed,
                )?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn remove_launches(context: &mut Context<'_>, replica: &Replica) -> Result<bool> {
    let mut done = true;
    for (request, stop, remove) in replica.retirement_launches() {
        done &= super::updates::remove_launch(context, request, stop, remove)?;
    }
    Ok(done)
}

fn launch_blocker(
    context: &Context<'_>,
    workload: &Workload,
    replica: &Replica,
    revision: &Revision,
) -> Result<Option<&'static str>> {
    if !context.store.group_launch_admitted(workload.id)? {
        return Ok(Some("waiting for job-group admission or cancellation"));
    }

    if revision.spec.launch.has_exclusive_storage()
        && workload.replicas.iter().any(|other| {
            other.id != replica.id
                && matches!(other.state, State::Retiring { .. } | State::Deleting { .. })
        })
    {
        return Ok(Some("waiting for exclusive-volume replica cleanup"));
    }

    if workload.managed_publications()
        && !revision.spec.launch.published_ports.is_empty()
        && !publishers::inspect(context.store, context.root, workload.id)?.bound
    {
        return Ok(Some(
            "waiting for a bound publisher with the required routing capabilities",
        ));
    }
    Ok(None)
}

fn launch_pending(context: &mut Context<'_>, workload: &Workload, replica: &Replica) -> Result<()> {
    let revision = context.store.find_workload_revision(replica.revision)?;
    if let Some(reason) = launch_blocker(context, workload, replica, &revision)? {
        context
            .store
            .block_replica(workload.id, replica.id, Some(reason.into()))?;
        return Ok(());
    }

    if fault::run_blocked(context.root, "workload_accepted", replica.run_request)? {
        return Ok(());
    }

    let environment = workload.replica_environment(replica);
    let launched =
        super::sources::launch(context, &revision, replica.run_request, true, &environment);
    let state = match launched {
        Ok(Some(creation)) => {
            if fault::run_blocked(context.root, "workload_created", replica.run_request)? {
                return Ok(());
            }
            State::Bound {
                instance: creation.instance.id,
            }
        }
        Ok(None) => {
            context.store.block_replica(workload.id, replica.id, None)?;
            return Ok(());
        }
        Err(error) if infrastructure(&error) => return Err(error),
        // Autoscaling and job groups hold here at the project's quota.
        Err(error) if matches!(error.category(), Category::Busy | Category::QuotaExceeded) => {
            context
                .store
                .block_replica(workload.id, replica.id, Some(reason::of(&error)))?;
            return Ok(());
        }
        Err(error) => State::Failed {
            reason: reason::of(&error),
        },
    };
    context
        .store
        .observe_replica(workload.id, replica.id, &replica.state, state)?;
    Ok(())
}

struct Retirement {
    drain_timeout_ms: u64,
    stop: RequestId,
    remove: RequestId,
}

fn retire(
    context: &mut Context<'_>,
    workload: &Workload,
    replica: &Replica,
    retirement: &Retirement,
    phase: &RetirementPhase,
) -> Result<()> {
    if fault::run_blocked(context.root, "scale_withdrawing", replica.run_request)? {
        return Ok(());
    }

    let instances = replica
        .retirement_launches()
        .iter()
        .map(|(request, ..)| {
            context
                .store
                .get_creation(*request)
                .map(|value| value.map(|value| value.instance))
        })
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    let revision = context.store.find_workload_revision(replica.revision)?;
    let publication =
        if workload.managed_publications() && !revision.spec.launch.published_ports.is_empty() {
            let ids = instances
                .iter()
                .map(|instance| instance.id)
                .collect::<Vec<_>>();
            let Some(publication) =
                publishers::withdrawn(context.store, context.root, workload.id, &ids)?
            else {
                return Ok(());
            };
            Some(publication)
        } else {
            None
        };
    let RetirementPhase::Draining { deadline } = phase else {
        let deadline = context.boot.after(retirement.drain_timeout_ms);
        let draining = State::Retiring {
            stop: retirement.stop,
            remove: retirement.remove,
            drain_timeout_ms: retirement.drain_timeout_ms,
            phase: RetirementPhase::Draining { deadline },
        };
        context
            .store
            .observe_replica(workload.id, replica.id, &replica.state, draining)?;
        return Ok(());
    };
    if fault::run_blocked(context.root, "scale_draining", replica.run_request)? {
        return Ok(());
    }

    let connected = publication.as_ref().is_some_and(|publication| {
        instances.iter().any(|instance| {
            publication
                .connections
                .get(&instance.attempt)
                .is_some_and(|count| *count > 0)
        })
    });
    if connected && deadline.boot_id == context.boot.boot_id && !deadline.reached_by(&context.boot)
    {
        return Ok(());
    }

    if remove_launches(context, replica)?
        && !fault::run_blocked(context.root, "scale_removed", replica.run_request)?
    {
        context
            .store
            .observe_replica(workload.id, replica.id, &replica.state, State::Removed)?;
    }
    Ok(())
}

fn publisher_stopped(
    store: &ControllerStore,
    root: &Path,
    workload: &Workload,
    revision: &Revision,
) -> Result<bool> {
    if workload.managed_publications() && !revision.spec.launch.published_ports.is_empty() {
        publishers::stopped(store, root, workload.id)
    } else {
        Ok(true)
    }
}
