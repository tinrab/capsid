use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    JobRunId, ObservedState, WorkloadId,
    api::{self, route},
    job::{Outcome, Run, State as JobState},
    workload::{Inspection, Lifecycle, State, UpdatePhase, UpdateState, Workload},
};

use crate::{exit, instance, output::Output, wait, workload::display};

pub(crate) const SETTLE_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) async fn submission(
    client: &Client,
    mut inspection: Inspection,
    wait: Option<Duration>,
    output: Output,
) -> Result<ExitCode> {
    let selected = inspection
        .job_submission
        .as_ref()
        .ok_or_else(|| Error::internal("daemon omitted the finite job submission identity"))?;
    let Some(timeout) = wait else {
        display::workload(&inspection, output)?;
        return Ok(ExitCode::SUCCESS);
    };
    let result = job(client, inspection.workload.id, selected.id, timeout, output).await?;
    inspection = client.get(&route::workload(inspection.workload.id)).await?;
    inspection.job_submission = Some(result.clone());
    display::workload(&inspection, output)?;
    Ok(job_exit(&result, output))
}

// Progress goes to stderr, except under --json.
pub(crate) async fn job(
    client: &Client,
    workload: WorkloadId,
    id: JobRunId,
    timeout: Duration,
    output: Output,
) -> Result<Run> {
    let path = route::workload(workload);
    let run_path = route::workload_run(workload, id);
    let mut previous = None;
    wait::until_changed(
        client,
        timeout,
        async || {
            let run: Run = client.get(&run_path).await?;
            match &run.state {
                JobState::Finished { .. } | JobState::Unknown { .. } => return Ok(Some(run)),
                JobState::Pending | JobState::Preparing { .. } if !output.json => {
                    let inspection: Inspection = client.get(&path).await?;
                    if let JobState::Preparing { attempt } = &run.state
                        && let Some(instance) = &inspection.instance
                        && instance.attempt == *attempt
                    {
                        instance::report_pending(instance, &mut previous, output);
                    } else if let Some(message) = pending_placement(&run, &inspection.workload)
                        && previous.as_ref() != Some(&message)
                    {
                        output.progress(&message);
                        previous = Some(message);
                    }
                }
                _ => {}
            }
            Ok(None)
        },
        || format!("job run {id} is still pending; use workload wait --run {id} to observe it"),
    )
    .await
}

fn pending_placement(run: &Run, workload: &Workload) -> Option<String> {
    if workload.job != Some(run.id) || !matches!(run.state, JobState::Pending) {
        return None;
    }

    let replica = workload
        .replicas
        .iter()
        .find(|replica| replica.state == State::Pending)?;
    let reason = &replica.blocked.as_ref()?.reason;
    Some(format!(
        "job run {} workload {} request {}: waiting for placement: {}",
        run.id, workload.id, replica.run_request, reason
    ))
}

pub(crate) fn job_exit(run: &Run, output: Output) -> ExitCode {
    match &run.state {
        JobState::Finished {
            result: Outcome::Exited { outcome, .. },
        } => exit::outcome(*outcome),
        JobState::Finished {
            result: Outcome::TimedOut { .. },
        } => ExitCode::from(api::EXIT_TIMED_OUT),
        JobState::Finished {
            result: Outcome::Cancelled { .. },
        } => ExitCode::from(exit::INTERRUPTED),
        JobState::Finished {
            result: Outcome::Failed { reason, .. },
        } => {
            output.progress(format_args!("job run {} failed: {reason}", run.id));
            ExitCode::from(exit::NO_OUTCOME)
        }
        JobState::Unknown { reason, .. } => {
            output.progress(format_args!(
                "job run {} outcome is unknown: {reason}; an explicit retry requires --allow-unknown",
                run.id
            ));
            ExitCode::from(exit::NO_OUTCOME)
        }
        _ => {
            output.progress(format_args!("job run {} has no terminal outcome", run.id));
            ExitCode::from(exit::NO_OUTCOME)
        }
    }
}

pub(crate) async fn removal(
    client: &Client,
    inspection: Inspection,
    timeout: Duration,
) -> Result<Inspection> {
    follow(client, inspection, timeout, |inspection| {
        Ok(inspection.workload.state == Lifecycle::Removed)
    })
    .await
}

pub(crate) async fn service(
    client: &Client,
    inspection: Inspection,
    timeout: Duration,
) -> Result<Inspection> {
    follow(client, inspection, timeout, |inspection| {
        if inspection.workload.state == Lifecycle::Removed {
            return Ok(true);
        }

        if inspection.workload.state == Lifecycle::Deleting {
            return Err(Error::conflict("workload removal is in progress"));
        }
        converged(inspection)
    })
    .await
}

// The submission that this command made is not part of later inspections, so
// it is carried along to tell when a newer change superseded it.
async fn follow(
    client: &Client,
    inspection: Inspection,
    timeout: Duration,
    done: impl Fn(&Inspection) -> Result<bool>,
) -> Result<Inspection> {
    let id = inspection.workload.id;
    let submission = inspection.submission.clone();
    let mut observed = wait::Observed::new(client, route::workload(id), inspection);
    wait::until_changed(
        client,
        timeout,
        async || {
            let mut inspection: Inspection = observed.next().await?;
            inspection.submission.clone_from(&submission);
            Ok(done(&inspection)?.then_some(inspection))
        },
        || {
            format!(
                "workload {id} is still pending; inspect it or retry with the same --request-id"
            )
        },
    )
    .await
}

// What the update this command follows says, when the controller tracks it:
// done, failed, or still going.
fn update_outcome(inspection: &Inspection) -> Result<Option<bool>> {
    let workload = &inspection.workload;
    let generation = inspection
        .submission
        .as_ref()
        .map_or(workload.template_generation, |selected| {
            selected.template_generation
        });
    let Some(status) = &workload.update_status else {
        return Ok(None);
    };
    if let Some(revert) = &status.reverts
        && revert.template_generation == generation
    {
        return Err(Error::internal(format!(
            "rollout failed: {}; reverted to revision {}",
            revert.reason, status.revision
        )));
    }

    if status.template_generation != generation {
        return Ok(None);
    }

    match &status.state {
        UpdateState::Failed { reason } => Err(Error::internal(format!("rollout failed: {reason}"))),
        // The revert is a new update, which the next inspection shows.
        UpdateState::Reverting { .. } => Ok(Some(false)),
        UpdateState::Paused => Ok(Some(true)),
        UpdateState::Progressing | UpdateState::Succeeded => Ok(None),
    }
}

fn converged(inspection: &Inspection) -> Result<bool> {
    let workload = &inspection.workload;
    if let Some(done) = update_outcome(inspection)? {
        return Ok(done);
    }

    // The controller fails the update for a replica that failed it, and may
    // revert it; wait for that instead of failing here.
    let tracked = workload
        .update_status
        .as_ref()
        .is_some_and(|status| status.template_generation == workload.template_generation);
    if let Some(selected) = &inspection.submission {
        // A system workload's count follows its workers, not the request.
        let current = selected.generation == workload.generation
            && selected.template_generation == workload.template_generation
            && selected.revision == workload.revision
            && (workload.system || selected.replicas == workload.desired_replicas);
        if !current {
            return Ok(true);
        }
    }

    let active = inspection
        .replicas
        .iter()
        .filter(|entry| {
            !matches!(
                entry.replica.state,
                State::Retiring { .. } | State::Deleting { .. } | State::Removed
            )
        })
        .count();
    let mut pending = active != usize::from(workload.desired_replicas)
        || workload.desired_replicas > 0
            && inspection
                .publication
                .as_ref()
                .is_some_and(|publication| !publication.bound);
    for entry in &inspection.replicas {
        if let Some(rollout) = &entry.replica.rollout
            && rollout.generation == workload.template_generation
            && !matches!(
                entry.replica.state,
                State::Retiring { .. } | State::Deleting { .. }
            )
        {
            match &rollout.phase {
                UpdatePhase::Failed { .. } if tracked && rollout.migration.is_none() => {
                    pending = true;
                    continue;
                }
                UpdatePhase::Failed { reason } => {
                    return Err(Error::internal(format!("rollout failed: {reason}")));
                }
                UpdatePhase::Succeeded => {}
                _ => {
                    pending = true;
                    continue;
                }
            }
        }
        match &entry.replica.state {
            State::Pending | State::Retiring { .. } | State::Deleting { .. } => pending = true,
            State::Failed { .. }
                if tracked && entry.replica.generation == workload.template_generation =>
            {
                pending = true;
            }
            State::Failed { reason } => {
                return Err(Error::internal(format!(
                    "replica {} failed: {reason}",
                    entry.replica.id
                )));
            }
            State::Bound { .. } => {
                if entry.replica.generation != workload.template_generation {
                    pending = true;
                }

                let readiness = entry
                    .instance
                    .as_ref()
                    .is_some_and(|instance| instance.spec.process.readiness.is_some());
                match entry.instance.as_ref().map(|instance| &instance.observed) {
                    None | Some(ObservedState::Pending { .. }) => pending = true,
                    Some(ObservedState::Running {
                        application_ready: false,
                        ..
                    }) if readiness => pending = true,
                    Some(
                        ObservedState::Failed { reason, .. } | ObservedState::Unknown { reason },
                    ) => {
                        return Err(Error::internal(format!(
                            "replica {} launch: {reason}",
                            entry.replica.id
                        )));
                    }
                    _ => {}
                }
            }
            State::Removed => {}
        }
    }
    Ok(!pending)
}

#[cfg(test)]
mod tests {
    use capsid_core::testing::Result;
    use capsid_model::{
        AttemptId, Name, ReplicaId, RequestId, RevisionId, placement::Blocked, workload::Replica,
    };

    use super::*;

    // A deployed job whose only replica is waiting for placement.
    fn pending() -> (Workload, Run) {
        let id = JobRunId::new();
        let revision = RevisionId::new();
        let workload = Workload {
            created_by: None,
            project: capsid_model::ProjectId::DEFAULT,
            failover: Default::default(),
            generation: 1,
            template_generation: 1,
            update: Default::default(),
            disruption: Default::default(),
            system: false,
            script_host: None,
            job: Some(id),
            schedule: None,
            replicas: vec![Replica {
                failure: None,
                generation: 1,
                id: ReplicaId::new(),
                ordinal: 0,
                node: None,
                run_request: RequestId::new(),
                revision,
                state: State::Pending,
                blocked: None,
                rollout: None,
            }],
            desired_replicas: 1,
            id: WorkloadId::new(),
            name: Name::workload_run(id.as_uuid()),
            revision,
            state: Lifecycle::Active,
            update_status: None,
            healthy: None,
            remove_volumes: false,
        };
        let run = Run {
            unavailability: None,
            id,
            workload: workload.id,
            revision,
            attempts: 0,
            last_failure: None,
            state: JobState::Pending,
        };
        (workload, run)
    }

    #[test]
    fn test_pending_placement_identifies_the_original_run_and_tracks_changed_blockers() -> Result {
        let (mut workload, mut run) = pending();
        let id = run.id;
        assert!(pending_placement(&run, &workload).is_none());
        workload.replicas[0].blocked =
            Some(Blocked::new("worker CPU capacity is unavailable", None));
        let first = pending_placement(&run, &workload).ok_or("missing CPU diagnostic")?;
        for identity in [
            id.to_string(),
            workload.id.to_string(),
            workload.replicas[0].run_request.to_string(),
        ] {
            assert!(first.contains(&identity));
        }
        assert_eq!(pending_placement(&run, &workload), Some(first.clone()));
        workload.replicas[0].blocked = Some(Blocked::new(
            "no compatible online worker supports finite jobs",
            None,
        ));
        assert_ne!(pending_placement(&run, &workload), Some(first));
        workload.job = Some(JobRunId::new());
        assert!(
            pending_placement(&run, &workload).is_none(),
            "new run supplied an old observer's diagnostic"
        );
        workload.job = Some(id);
        run.state = JobState::Preparing {
            attempt: AttemptId::new(),
        };
        assert!(pending_placement(&run, &workload).is_none());
        Ok(())
    }
}
