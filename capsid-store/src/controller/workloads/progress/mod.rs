use capsid_authority::Transaction;
use capsid_database::{Result, StoreError};
use capsid_model::{
    publication::SPLIT_PERCENT,
    time::UnixMillis,
    workload::{
        Lifecycle, Replica, Revert, State, UpdatePhase, UpdateSettings, UpdateState, UpdateStatus,
        Workload,
    },
};

use crate::controller::{
    instances::find_instance,
    workloads::{
        deploy::roll_back,
        rollout::abort_rollout,
        scaling::{active, start_rollout},
    },
};

// What the replicas say about the update to the current template generation.
struct Survey {
    // Replicas on the revision, bound to an instance.
    updated: u16,

    // Rollouts of a replica still under way, including node moves.
    running: usize,

    // Replicas that started on the revision or have a rollout to it.
    started: u16,

    failure: Option<String>,

    // Every replica is on the revision and serving.
    complete: bool,
}

fn survey(tx: &Transaction<'_>, workload: &Workload) -> Result<Survey> {
    let generation = workload.template_generation;
    let mut survey = Survey {
        updated: 0,
        running: 0,
        started: 0,
        failure: None,
        complete: true,
    };
    let mut count = 0;
    for replica in workload.replicas.iter().filter(|replica| active(replica)) {
        count += 1;
        let rollout = replica.rollout.as_ref();
        if rollout.is_some_and(|rollout| !rollout.phase.terminal()) {
            survey.running += 1;
            survey.complete = false;
        }

        if replica.targets(generation) {
            survey.started += 1;
        }

        if let Some(reason) = failure(replica, generation) {
            survey.failure.get_or_insert(reason);
        }

        let serving = match replica.state {
            State::Bound { instance } if replica.generation == generation => {
                survey.updated += 1;
                find_instance(tx, instance)?.serves_traffic()
            }
            _ => false,
        };
        survey.complete &= serving;
    }

    survey.complete &= count == usize::from(workload.desired_replicas);
    Ok(survey)
}

// Why a replica failed the update, if it did; a failed node move is not the
// update's failure.
fn failure(replica: &Replica, generation: u64) -> Option<String> {
    if let Some(rollout) = &replica.rollout
        && rollout.generation == generation
        && rollout.migration.is_none()
        && let UpdatePhase::Failed { reason } = &rollout.phase
    {
        return Some(format!("replica {} failed: {reason}", replica.ordinal));
    }

    match &replica.state {
        State::Failed { reason } if replica.generation == generation => {
            Some(format!("replica {} failed: {reason}", replica.ordinal))
        }
        _ => None,
    }
}

fn deadline(settings: &UpdateSettings, from: UnixMillis) -> Option<UnixMillis> {
    (settings.progress_deadline_ms > 0)
        .then(|| UnixMillis::from_ms(from.as_ms().saturating_add(settings.progress_deadline_ms)))
}

// Brings the status of the workload's current update up to date with its
// replicas: an update succeeds once every replica serves the revision,
// pauses after its canaries, and fails on a failed replica or a missed
// progress deadline. A new template generation starts a new status.
pub(crate) fn track(tx: &Transaction<'_>, workload: &mut Workload, wall: UnixMillis) -> Result<()> {
    if workload.job.is_some() || workload.state != Lifecycle::Active {
        return Ok(());
    }

    if workload
        .update_status
        .as_ref()
        .is_none_or(|status| status.template_generation != workload.template_generation)
    {
        let mut status = UpdateStatus::new(workload.template_generation, workload.revision, wall);
        status.deadline = deadline(&workload.update, wall);
        status.traffic = workload.update.canary_traffic;
        workload.update_status = Some(status);
    }

    let survey = survey(tx, workload)?;
    let settings = &workload.update;
    let Some(status) = workload.update_status.as_mut() else {
        return Ok(());
    };
    if !matches!(status.state, UpdateState::Progressing | UpdateState::Paused) {
        return Ok(());
    }

    if let Some(reason) = survey.failure {
        return fail(tx, workload, reason);
    }

    if survey.complete {
        status.state = UpdateState::Succeeded;
        status.updated = survey.updated;
        status.deadline = None;
        if workload.desired_replicas > 0 {
            workload.healthy = Some(status.revision);
        }
        return Ok(());
    }

    if status.state == UpdateState::Paused {
        return Ok(());
    }

    if survey.updated > status.updated {
        status.updated = survey.updated;
        status.deadline = deadline(settings, wall);
    }

    if status.deadline.is_some_and(|deadline| wall >= deadline) {
        let reason = format!(
            "no replica finished updating within {} ms; {} of {} are on the revision",
            settings.progress_deadline_ms, survey.updated, workload.desired_replicas
        );
        return fail(tx, workload, reason);
    }

    if settings.canary > 0
        && !status.promoted
        && survey.started >= settings.canary
        && survey.running == 0
    {
        status.state = UpdateState::Paused;
        status.deadline = None;
    }
    Ok(())
}

// Lets a canary update that paused go on to the remaining replicas.
// Promoting again does nothing.
pub(crate) fn promote(workload: &mut Workload, wall: UnixMillis) -> Result<()> {
    let deadline = deadline(&workload.update, wall);
    match workload.update_status.as_mut() {
        Some(status) if status.state == UpdateState::Paused => {
            status.promoted = true;
            status.state = UpdateState::Progressing;
            status.deadline = deadline;
            Ok(())
        }
        Some(status) if status.promoted && status.state == UpdateState::Progressing => Ok(()),
        _ => Err(StoreError::conflict(
            "the workload has no canary update waiting for promotion",
        )),
    }
}

// Sets the canaries' share of traffic while the update waits for promotion.
pub(crate) fn set_traffic(workload: &mut Workload, percent: u8) -> Result<()> {
    if !SPLIT_PERCENT.contains(&percent) {
        return Err(StoreError::invalid("traffic must be 1..99 percent"));
    }

    match workload.update_status.as_mut() {
        Some(status) if status.state == UpdateState::Paused => {
            status.traffic = Some(percent);
            Ok(())
        }
        _ => Err(StoreError::conflict(
            "the workload has no canary update waiting for promotion",
        )),
    }
}

// Halts the update and aborts the rollouts it started. With `auto_revert`,
// the workload goes back to its last healthy revision once those rollouts
// settle, unless this update is itself a revert.
fn fail(tx: &Transaction<'_>, workload: &mut Workload, reason: String) -> Result<()> {
    let healthy = workload.healthy;
    let auto_revert = workload.update.auto_revert;
    let Some(status) = workload.update_status.as_mut() else {
        return Ok(());
    };
    let aborted = format!("update failed: {reason}");
    status.deadline = None;
    status.state = match healthy {
        Some(revision)
            if auto_revert && status.reverts.is_none() && revision != status.revision =>
        {
            UpdateState::Reverting { reason, revision }
        }
        _ => UpdateState::Failed { reason },
    };
    for replica in &mut workload.replicas {
        if replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| rollout.migration.is_none())
        {
            abort_rollout(tx, replica, &aborted)?;
        }
    }
    Ok(())
}

// Rolls a workload whose update is reverting back to its healthy revision,
// once no replica is mid-rollout.
pub(crate) fn revert(
    tx: &Transaction<'_>,
    workload: &mut Workload,
    wall: UnixMillis,
) -> Result<()> {
    let Some(UpdateStatus {
        template_generation,
        revision: failed,
        state: UpdateState::Reverting { reason, revision },
        ..
    }) = workload.update_status.clone()
    else {
        return Ok(());
    };
    if workload.replicas.iter().any(|replica| {
        replica
            .rollout
            .as_ref()
            .is_some_and(|rollout| !rollout.phase.terminal())
    }) {
        return Ok(());
    }

    let before = workload.clone();
    if let Err(error) = roll_back(tx, workload, revision) {
        if error.is_infrastructure() {
            return Err(error);
        }

        *workload = before;
        if let Some(status) = workload.update_status.as_mut() {
            status.state = UpdateState::Failed {
                reason: format!("{reason}; reverting to revision {revision} failed: {error}"),
            };
        }
        return Ok(());
    }

    let mut status = UpdateStatus::new(workload.template_generation, revision, wall);
    status.deadline = deadline(&workload.update, wall);
    status.reverts = Some(Revert {
        template_generation,
        revision: failed,
        reason,
    });
    workload.update_status = Some(status);
    start_rollout(tx, workload, wall)
}

#[cfg(test)]
mod tests;
