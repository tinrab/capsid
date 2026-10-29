//! One candidate, durable promotion, acknowledged routing, and confirmed cleanup.

use super::{Replica, UpdatePhase, UpdateStrategy, Workload};
use crate::{
    domain::{DesiredState, ObservedState, OperationKind, RequestId, RunState},
    host,
    runs::RunError,
    store::{ControllerStore, StoreError},
    worker::Worker,
};
use std::{io, path::Path};

/// Cleanup uses stable child requests and waits for instance-owned resource removal.
pub(crate) fn remove_launch(
    root: &Path,
    worker: &Worker,
    store: &mut ControllerStore,
    request: RequestId,
    stop: RequestId,
    remove: RequestId,
) -> Result<bool, RunError> {
    if let Some(creation) = store.creation(request)? {
        let instance = creation.instance;
        match instance.observed {
            ObservedState::Removed => return Ok(true),
            _ if instance.desired == DesiredState::Absent => {}
            ObservedState::Stopped { .. } | ObservedState::Failed { .. } => {
                if instance.worker.is_some() {
                    if store.capture_remote_service_completion(&instance)? {
                        store.service_request(instance.id, remove, OperationKind::Remove)?;
                    }
                    return Ok(false);
                }
                if !worker.instance_terminated(&instance)? {
                    return Ok(false);
                }
                let directory = root.join("attempts").join(instance.attempt.to_string());
                let read = |name: &str| -> io::Result<crate::logs::RetainedLog> {
                    match host::read_json(&directory.join(name)) {
                        Ok(value) => Ok(value),
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {
                            Ok(Default::default())
                        }
                        Err(error) => Err(error),
                    }
                };
                store.capture_service_completion(
                    instance.id,
                    instance.attempt,
                    &read("application-log.json")?,
                    &read("serial-log.json")?,
                )?;
                store.service_request(instance.id, remove, OperationKind::Remove)?;
            }
            _ => {
                store.service_request(instance.id, stop, OperationKind::Stop)?;
            }
        }
        return Ok(false);
    }
    if let Some(intent) = store.run_intent(request)?
        && matches!(intent.state, RunState::Pending { .. })
    {
        store.cancel_run(request)?;
    }
    Ok(true)
}

fn ready(instance: &crate::domain::Instance) -> bool {
    instance.desired == DesiredState::Running
        && matches!(
            instance.observed,
            ObservedState::Running {
                application_ready: true,
                ..
            }
        )
        || instance.desired == DesiredState::Running
            && instance.spec.process.readiness.is_none()
            && matches!(instance.observed, ObservedState::Running { .. })
}

pub(super) fn poll(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &crate::management::Jobs,
    workload: &Workload,
    replica: &Replica,
) -> Result<(), RunError> {
    let Some(rollout) = &replica.rollout else {
        return Ok(());
    };
    let next =
        advance(root, worker, store, management, workload, replica).map_err(|error| match error {
            RunError::Store(StoreError::Busy(reason)) => {
                RunError::Io(io::Error::new(io::ErrorKind::WouldBlock, reason))
            }
            other => other,
        });
    match next {
        Err(RunError::Store(
            error @ (StoreError::Sqlite(_)
            | StoreError::Json(_)
            | StoreError::Io(_)
            | StoreError::Authority(_)),
        )) => Err(error.into()),
        Err(RunError::Io(error))
            if error.kind() == io::ErrorKind::WouldBlock
                && matches!(rollout.phase, UpdatePhase::Preparing { .. }) =>
        {
            store.advance_rollout(
                workload.id,
                replica.id,
                rollout,
                UpdatePhase::Preparing {
                    blocked: Some(error.to_string().chars().take(8192).collect()),
                },
                None,
            )?;
            Ok(())
        }
        Err(error)
            if matches!(
                rollout.phase,
                UpdatePhase::Retiring | UpdatePhase::Aborting { .. }
            ) =>
        {
            Err(error)
        }
        Err(error) => {
            store.advance_rollout(
                workload.id,
                replica.id,
                rollout,
                UpdatePhase::Aborting {
                    reason: error.to_string().chars().take(8192).collect(),
                },
                None,
            )?;
            Ok(())
        }
        value => value,
    }
}

fn advance(
    root: &Path,
    worker: &mut Worker,
    store: &mut ControllerStore,
    management: &crate::management::Jobs,
    workload: &Workload,
    replica: &Replica,
) -> Result<(), RunError> {
    let Some(rollout) = &replica.rollout else {
        return Ok(());
    };
    let now = host::boot_time()?;
    let candidate = store
        .creation(rollout.selection.run_request)?
        .map(|value| value.instance);
    let old = store.get(&rollout.previous_instance.to_string())?;
    if matches!(
        rollout.phase,
        UpdatePhase::Preparing { .. } | UpdatePhase::Starting { .. }
    ) && store.manually_stopped(&old)?
    {
        return Err(
            io::Error::other("serving instance was manually stopped during rollout").into(),
        );
    }
    match &rollout.phase {
        UpdatePhase::Preparing { .. } => {
            let current = store.workload_revision(replica.revision)?;
            if !current.spec.publish.is_empty()
                && crate::publication::inspect(root, workload.id)?.route_fencing_version
                    != Some(crate::publication::FENCING_VERSION)
            {
                return Err(io::Error::new(io::ErrorKind::WouldBlock,"service publisher predates safe route acknowledgement; recreate the declaration or wait for publisher recovery with the upgraded executable").into());
            }
            if crate::fault::run_blocked(root, "rollout_accepted", rollout.selection.run_request)? {
                return Ok(());
            }
            if let Some(_candidate) = &candidate {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Starting {
                        deadline: now.after(rollout.settings.ready_timeout_ms),
                    },
                    None,
                )?;
                return Ok(());
            }
            if rollout.settings.strategy == UpdateStrategy::StopBeforeStart {
                store.service_request(old.id, rollout.stop, OperationKind::Stop)?;
                if !matches!(
                    old.observed,
                    ObservedState::Stopped { .. } | ObservedState::Failed { .. }
                ) {
                    return Ok(());
                }
                let terminated = if old.worker.is_some() {
                    store.remote_restart_ready(&old)?
                } else {
                    worker.instance_terminated(&old)?
                };
                if !terminated || management.busy(old.id) {
                    return Err(io::Error::new(
                        io::ErrorKind::WouldBlock,
                        "previous execution or management VM still owns exclusive storage",
                    )
                    .into());
                }
            }
            let revision = store.workload_revision(rollout.selection.revision)?;
            if crate::fault::run_blocked(root, "rollout_capacity", rollout.selection.run_request)? {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "insufficient replacement capacity (injected)",
                )
                .into());
            }
            if matches!(revision.spec.placement, super::Placement::Local) {
                worker.admit_replacement(
                    &revision.spec.run(revision.id).resources,
                    revision.spec.egress,
                    revision.spec.private_network.is_some(),
                    &store.list()?,
                )?;
            }
            store.request_revision_source(revision.id)?;
            if crate::fault::run_blocked(
                root,
                "rollout_before_create",
                rollout.selection.run_request,
            )? {
                return Ok(());
            }
            match super::sources::launch(
                root,
                worker,
                store,
                &revision,
                rollout.selection.run_request,
                true,
            )? {
                Some(_) => store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Starting {
                        deadline: now.after(rollout.settings.ready_timeout_ms),
                    },
                    None,
                )?,
                None => {
                    if !matches!(rollout.phase, UpdatePhase::Preparing { blocked: None }) {
                        store.advance_rollout(
                            workload.id,
                            replica.id,
                            rollout,
                            UpdatePhase::Preparing { blocked: None },
                            None,
                        )?;
                    }
                }
            }
        }
        UpdatePhase::Starting { deadline } => {
            if crate::fault::run_blocked(root, "rollout_created", rollout.selection.run_request)? {
                return Ok(());
            }
            let candidate =
                candidate.ok_or_else(|| io::Error::other("candidate instance disappeared"))?;
            if deadline.boot_id != now.boot_id || deadline.reached_by(&now) {
                return Err(io::Error::other(format!(
                    "candidate startup/readiness deadline expired; {}",
                    candidate.observed
                ))
                .into());
            }
            if ready(&candidate) {
                if crate::fault::run_blocked(root, "rollout_ready", rollout.selection.run_request)?
                {
                    return Ok(());
                }
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Switching,
                    Some(candidate.id),
                )?;
            } else if matches!(
                candidate.observed,
                ObservedState::Failed { .. }
                    | ObservedState::Stopped { .. }
                    | ObservedState::Unknown { .. }
            ) {
                return Err(io::Error::other(format!(
                    "candidate failed readiness or startup: {:?}",
                    candidate.observed
                ))
                .into());
            }
        }
        UpdatePhase::Switching | UpdatePhase::Draining { .. } => {
            if crate::fault::run_blocked(root, "rollout_promoted", rollout.selection.run_request)? {
                return Ok(());
            }
            let candidate =
                candidate.ok_or_else(|| io::Error::other("promoted candidate disappeared"))?;
            if store.manually_stopped(&candidate)? {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Retiring,
                    None,
                )?;
                return Ok(());
            }
            if !ready(&candidate) {
                return Err(io::Error::other(
                    "promoted candidate lost readiness before retirement",
                )
                .into());
            }
            let revision = store.workload_revision(rollout.selection.revision)?;
            if !revision.spec.publish.is_empty() {
                let Some(publication) = crate::publication::acknowledged(root, workload.id)? else {
                    return Ok(());
                };
                if !publication.targets.iter().any(|target| {
                    target.revision == rollout.selection.revision
                        && target.instance == candidate.id
                        && target.attempt == candidate.attempt
                }) || publication
                    .targets
                    .iter()
                    .any(|target| target.instance == old.id)
                {
                    return Ok(());
                }
                if let UpdatePhase::Draining { deadline } = &rollout.phase
                    && deadline.boot_id == now.boot_id
                    && !deadline.reached_by(&now)
                    && publication
                        .connections
                        .get(&old.attempt)
                        .is_some_and(|count| *count > 0)
                {
                    return Ok(());
                }
            }
            if matches!(rollout.phase, UpdatePhase::Switching) {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Draining {
                        deadline: now.after(rollout.settings.drain_timeout_ms),
                    },
                    None,
                )?;
            } else {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Retiring,
                    None,
                )?;
            }
        }
        UpdatePhase::Retiring => {
            if crate::fault::run_blocked(root, "rollout_retiring", rollout.selection.run_request)? {
                return Ok(());
            }
            if remove_launch(
                root,
                worker,
                store,
                rollout.previous.run_request,
                rollout.stop,
                rollout.remove,
            )? {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Succeeded,
                    None,
                )?;
            }
        }
        UpdatePhase::Aborting { reason } => {
            if crate::fault::run_blocked(root, "rollout_aborting", rollout.selection.run_request)? {
                return Ok(());
            }
            if remove_launch(
                root,
                worker,
                store,
                rollout.selection.run_request,
                rollout.cancel_stop,
                rollout.cancel_remove,
            )? {
                store.advance_rollout(
                    workload.id,
                    replica.id,
                    rollout,
                    UpdatePhase::Failed {
                        reason: reason.clone(),
                    },
                    None,
                )?;
            }
        }
        UpdatePhase::Succeeded | UpdatePhase::Failed { .. } => {}
    }
    Ok(())
}
