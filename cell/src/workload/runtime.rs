//! Reuse durable run acquisition and ordinary instance teardown.

use std::{io, path::Path};

use crate::{
    runs::RunError,
    store::{ControllerStore, StoreError},
    worker::Worker,
};

use super::{Inspection, Revision, State, Workload};

pub(crate) fn inspect(
    root: &Path,
    store: &ControllerStore,
    workload: Workload,
) -> Result<Inspection, RunError> {
    let revision = store.workload_revision(workload.revision)?;
    let replicas = workload
        .replicas
        .iter()
        .map(|replica| {
            let instance = store
                .creation(replica.run_request)?
                .map(|creation| creation.instance);
            let candidate = replica
                .rollout
                .as_ref()
                .map(|rollout| {
                    store
                        .creation(rollout.selection.run_request)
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
                let source = store.revision_source(selected_revision)?;
                (source.state != super::AcquisitionState::Deferred).then_some(source)
            } else {
                None
            };
            Ok::<_, StoreError>(super::ReplicaInspection {
                replica: replica.clone(),
                source: store.revision_source(replica.revision)?,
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
    let publication = if workload.managed_publications
        && !revision.spec.publish.is_empty()
        && workload.state != super::Lifecycle::Removed
    {
        Some(crate::publication::inspect(root, workload.id)?)
    } else {
        None
    };
    let autoscale = store
        .autoscale(workload.id)?
        .map(|control| {
            let queue = if matches!(
                control.policy.source,
                crate::autoscale::Source::Queue { .. }
            ) {
                Some(store.autoscale_queue(workload.id)?)
            } else {
                None
            };
            let lifecycle = queue
                .as_ref()
                .map(|queue| {
                    Ok::<_, StoreError>(crate::autoscale::ExecutionLifecycle::observe(
                        &control,
                        queue,
                        &workload,
                        &store.workload_instances(workload.id)?,
                    ))
                })
                .transpose()?;
            let http_lifecycle =
                if matches!(control.policy.source, crate::autoscale::Source::Http { .. }) {
                    Some(crate::autoscale::ExecutionLifecycle::execution(
                        &control,
                        &workload,
                        &store.workload_instances(workload.id)?,
                    ))
                } else {
                    None
                };
            let mut inspection = crate::autoscale::Inspection::new(
                control,
                queue,
                &crate::host::boot_time()?,
                lifecycle,
            );
            inspection.http_lifecycle = http_lifecycle;
            Ok::<_, RunError>(inspection)
        })
        .transpose()?;
    Ok(Inspection {
        autoscale,
        source: store.revision_source(workload.revision)?,
        replicas,
        job: workload
            .job
            .map(|id| store.job_run(&workload.id.to_string(), id))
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

pub(crate) fn poll(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &crate::management::Jobs,
) -> Result<(), RunError> {
    if let Some((epoch, nodes)) = crate::cluster::worker_inventory(root)? {
        store.observe_worker_availability(epoch, &crate::host::boot_time()?, &nodes)?;
    }
    for workload in store.dispatch_workloads()? {
        if workload.state == super::Lifecycle::Removed {
            continue;
        }
        store.reconcile_workload(workload.id)?;
        let workload = store.workload(&workload.id.to_string())?;
        for replica in &workload.replicas {
            poll_replica(root, worker, store, management, &workload, replica)?;
        }
        let current = store.workload(&workload.id.to_string())?;
        if current.state == super::Lifecycle::Deleting
            && current
                .replicas
                .iter()
                .all(|replica| replica.state == State::Removed)
        {
            let revision = store.workload_revision(current.revision)?;
            if publisher_stopped(root, &current, &revision)? {
                store.finish_workload_removal(current.id)?;
            }
        }
    }
    Ok(())
}

fn poll_replica(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &crate::management::Jobs,
    workload: &Workload,
    replica: &super::Replica,
) -> Result<(), RunError> {
    if workload.state == super::Lifecycle::Active
        && matches!(replica.state, State::Bound { .. })
        && let Some(rollout) = &replica.rollout
        && !rollout.phase.terminal()
    {
        return super::updates::poll(root, worker, store, management, workload, replica);
    }
    let revision = store.workload_revision(replica.revision)?;
    match &replica.state {
        State::Pending if workload.state == super::Lifecycle::Active => {
            if !store.group_launch_admitted(workload.id)? {
                store.block_replica(
                    workload.id,
                    replica.id,
                    Some("waiting for job-group admission or cancellation".into()),
                )?;
                return Ok(());
            }
            if revision.spec.has_exclusive_storage()
                && workload.replicas.iter().any(|other| {
                    other.id != replica.id
                        && matches!(other.state, State::Retiring { .. } | State::Deleting { .. })
                })
            {
                store.block_replica(
                    workload.id,
                    replica.id,
                    Some("waiting for exclusive-volume replica cleanup".into()),
                )?;
                return Ok(());
            }
            if workload.managed_publications && !revision.spec.publish.is_empty() {
                let publication = crate::publication::inspect(root, workload.id)?;
                if !publication.bound
                    || workload.desired_replicas > 1
                        && (publication.route_set_version
                            != Some(crate::publication::ROUTE_SET_VERSION)
                            || publication.route_fencing_version
                                != Some(crate::publication::FENCING_VERSION))
                {
                    store.block_replica(
                        workload.id,
                        replica.id,
                        Some(
                            "waiting for a bound publisher with the required routing capabilities"
                                .into(),
                        ),
                    )?;
                    return Ok(());
                }
            }
            if crate::fault::run_blocked(root, "workload_accepted", replica.run_request)? {
                return Ok(());
            }
            let state = match super::sources::launch(
                root,
                worker,
                store,
                &revision,
                replica.run_request,
                true,
            ) {
                Ok(Some(creation)) => {
                    if crate::fault::run_blocked(root, "workload_created", replica.run_request)? {
                        return Ok(());
                    }
                    State::Bound {
                        instance: creation.instance.id,
                    }
                }
                Ok(None) => {
                    store.block_replica(workload.id, replica.id, None)?;
                    return Ok(());
                }
                Err(RunError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock => {
                    store.block_replica(workload.id, replica.id, Some(error.to_string()))?;
                    return Ok(());
                }
                Err(RunError::Store(StoreError::Busy(reason))) => {
                    store.block_replica(workload.id, replica.id, Some(reason.into()))?;
                    return Ok(());
                }
                Err(
                    error @ RunError::Store(
                        StoreError::Sqlite(_)
                        | StoreError::Json(_)
                        | StoreError::Io(_)
                        | StoreError::Authority(_),
                    ),
                ) => {
                    return Err(error);
                }
                Err(error) => State::Failed {
                    reason: error.to_string().chars().take(8192).collect(),
                },
            };
            store.observe_replica(workload.id, replica.id, &replica.state, state)?;
        }
        State::Retiring {
            drain_timeout_ms,
            phase,
            stop,
            remove,
        } => {
            if crate::fault::run_blocked(root, "scale_withdrawing", replica.run_request)? {
                return Ok(());
            }
            let launches = replica.retirement_launches();
            let instances = launches
                .iter()
                .map(|(request, ..)| {
                    store
                        .creation(*request)
                        .map(|value| value.map(|value| value.instance))
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>();
            let publication = if workload.managed_publications && !revision.spec.publish.is_empty()
            {
                let ids = instances
                    .iter()
                    .map(|instance| instance.id)
                    .collect::<Vec<_>>();
                let Some(publication) = crate::publication::withdrawn(root, workload.id, &ids)?
                else {
                    return Ok(());
                };
                Some(publication)
            } else {
                None
            };
            let now = crate::host::boot_time()?;
            match phase {
                super::RetirementPhase::Withdrawing => {
                    store.observe_replica(
                        workload.id,
                        replica.id,
                        &replica.state,
                        State::Retiring {
                            stop: *stop,
                            remove: *remove,
                            drain_timeout_ms: *drain_timeout_ms,
                            phase: super::RetirementPhase::Draining {
                                deadline: now.after(*drain_timeout_ms),
                            },
                        },
                    )?;
                }
                super::RetirementPhase::Draining { deadline } => {
                    if crate::fault::run_blocked(root, "scale_draining", replica.run_request)? {
                        return Ok(());
                    }
                    let connected = publication.as_ref().is_some_and(|publication| {
                        instances.iter().any(|instance| {
                            publication
                                .connections
                                .get(&instance.attempt)
                                .copied()
                                .unwrap_or(0)
                                > 0
                        })
                    });
                    if connected && deadline.boot_id == now.boot_id && !deadline.reached_by(&now) {
                        return Ok(());
                    }
                    let mut done = true;
                    for (request, stop, remove) in launches {
                        done &= super::updates::remove_launch(
                            root, worker, store, request, stop, remove,
                        )?;
                    }
                    if done
                        && !crate::fault::run_blocked(root, "scale_removed", replica.run_request)?
                    {
                        store.observe_replica(
                            workload.id,
                            replica.id,
                            &replica.state,
                            State::Removed,
                        )?;
                    }
                }
            }
        }
        State::Deleting { .. } => {
            if crate::fault::run_blocked(root, "workload_deleting", replica.run_request)? {
                return Ok(());
            }
            let mut done = true;
            for (request, stop, remove) in replica.retirement_launches() {
                done &= super::updates::remove_launch(root, worker, store, request, stop, remove)?;
            }
            if done && !crate::fault::run_blocked(root, "workload_removed", replica.run_request)? {
                store.observe_replica(workload.id, replica.id, &replica.state, State::Removed)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn publisher_stopped(root: &Path, workload: &Workload, revision: &Revision) -> io::Result<bool> {
    if workload.managed_publications && !revision.spec.publish.is_empty() {
        crate::publication::stopped(root, workload.id)
    } else {
        Ok(true)
    }
}
