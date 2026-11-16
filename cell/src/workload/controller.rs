use std::{io, path::Path};

use super::{
    Inspection, Lifecycle, Replica, RetirementPhase, Revision, State, Workload, infrastructure,
};
use crate::{
    autoscale::{ExecutionLifecycle, Source},
    cluster,
    controller::Context,
    domain::{RequestId, WorkloadId},
    error::{Category, Error, Result},
    fault, host, management, reason,
    store::{ControllerStore, StoreError},
};

pub(crate) fn inspect(
    root: &Path,
    store: &ControllerStore,
    workload: Workload,
) -> Result<Inspection, Error> {
    let revision = store.find_workload_revision(workload.revision)?;
    let replicas = workload
        .replicas
        .iter()
        .map(|replica| {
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
                (source.state != super::AcquisitionState::Deferred).then_some(source)
            } else {
                None
            };
            Ok::<_, StoreError>(super::ReplicaInspection {
                replica: replica.clone(),
                source: store.find_revision_source(replica.revision)?,
                instance,
                candidate,
                acquisition,
            })
        })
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
        Some(crate::publication::inspect(root, workload.id)?)
    } else {
        None
    };
    let autoscale = store
        .get_autoscale(workload.id)?
        .map(|control| {
            let queue = if matches!(control.policy.source, Source::Queue { .. }) {
                Some(store.autoscale_queue(workload.id)?)
            } else {
                None
            };
            let lifecycle = queue
                .as_ref()
                .map(|queue| {
                    Ok::<_, StoreError>(ExecutionLifecycle::observe(
                        &control,
                        queue,
                        &workload,
                        &store.list_workload_instances(workload.id)?,
                    ))
                })
                .transpose()?;
            let http_lifecycle = if matches!(control.policy.source, Source::Http { .. }) {
                Some(ExecutionLifecycle::execution(
                    &control,
                    &workload,
                    &store.list_workload_instances(workload.id)?,
                ))
            } else {
                None
            };
            let mut inspection =
                crate::autoscale::Inspection::new(control, queue, &host::boot_time()?, lifecycle);
            inspection.http_lifecycle = http_lifecycle;
            Ok::<_, Error>(inspection)
        })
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

pub(crate) fn poll(context: &mut Context<'_>, management: &management::Controller) -> Result<()> {
    if let Some((epoch, nodes)) = cluster::worker_inventory(context.root)? {
        context
            .store
            .observe_worker_availability(epoch, &context.boot, &nodes)?;
    }

    for workload in context.store.dispatch_workloads()? {
        if workload.state == Lifecycle::Removed {
            continue;
        }

        context
            .store
            .reconcile_workload(workload.id, context.unix_ms)?;
        let workload = context.store.find_workload(workload.id)?;
        for replica in &workload.replicas {
            poll_replica(context, management, &workload, replica)?;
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
    if publisher_stopped(context.root, &current, &revision)? {
        context.store.finish_workload_removal(current.id)?;
    }
    Ok(())
}

fn poll_replica(
    context: &mut Context<'_>,
    management: &management::Controller,
    workload: &Workload,
    replica: &Replica,
) -> Result<()> {
    if workload.state == Lifecycle::Active
        && matches!(replica.state, State::Bound { .. })
        && let Some(rollout) = &replica.rollout
        && !rollout.phase.terminal()
    {
        return super::updates::poll(context, management, workload, replica);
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
        && !crate::publication::inspect(context.root, workload.id)?.bound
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
        Err(error) if error.category() == Category::Busy => {
            context
                .store
                .block_replica(workload.id, replica.id, Some(error.to_string()))?;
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
            let Some(publication) = crate::publication::withdrawn(context.root, workload.id, &ids)?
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

fn publisher_stopped(root: &Path, workload: &Workload, revision: &Revision) -> io::Result<bool> {
    if workload.managed_publications() && !revision.spec.launch.published_ports.is_empty() {
        Ok(crate::publication::stopped(root, workload.id)?)
    } else {
        Ok(true)
    }
}
