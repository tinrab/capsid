use std::{process::ExitCode, time::Duration};

use cell::{
    client::{Client, route},
    domain::{JobRunId, ObservedState, WorkloadId},
    error::{Error, Result},
    job::{Outcome, Run, State as JobState},
    workload::{Inspection, Lifecycle, State, UpdatePhase, Workload},
};

use super::display;
use crate::{exit, instances, wait};

const TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) async fn submission(
    client: &Client,
    mut inspection: Inspection,
    detach: bool,
    json: bool,
) -> Result<ExitCode> {
    let selected = inspection
        .job_submission
        .as_ref()
        .ok_or_else(|| Error::internal("daemon omitted the finite job submission identity"))?;
    if detach {
        display::workload(&inspection, json)?;
        return Ok(ExitCode::SUCCESS);
    }

    let result = job(client, inspection.workload.id, selected.id).await?;
    inspection = client
        .get(&route::item(route::WORKLOADS, inspection.workload.id))
        .await?;
    inspection.job_submission = Some(result.clone());
    display::workload(&inspection, json)?;
    Ok(job_exit(&result))
}

pub(crate) async fn job(client: &Client, workload: WorkloadId, id: JobRunId) -> Result<Run> {
    let path = route::item(route::WORKLOADS, workload);
    let run_path = format!("{path}/runs/{id}");
    let mut previous = None;
    wait::until(
        TIMEOUT,
        async || {
            let run: Run = client.get(&run_path).await?;
            match &run.state {
                JobState::Finished { .. } | JobState::Unknown { .. } => return Ok(Some(run)),
                JobState::Pending | JobState::Preparing { .. } => {
                    let inspection: Inspection = client.get(&path).await?;
                    if let JobState::Preparing { attempt } = &run.state
                        && let Some(instance) = &inspection.instance
                        && instance.attempt == *attempt
                    {
                        instances::report_pending(instance, &mut previous);
                    } else if let Some(message) = pending_placement(&run, &inspection.workload)
                        && previous.as_ref() != Some(&message)
                    {
                        eprintln!("{message}");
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
    let reason = replica.blocked.as_deref()?;
    Some(format!(
        "job run {} workload {} request {}: waiting for placement: {}",
        run.id, workload.id, replica.run_request, reason
    ))
}

pub(crate) fn job_exit(run: &Run) -> ExitCode {
    match &run.state {
        JobState::Finished {
            result: Outcome::Exited { outcome, .. },
        } => exit::outcome(*outcome),
        JobState::Finished {
            result: Outcome::TimedOut { .. },
        } => ExitCode::from(exit::TIMED_OUT),
        JobState::Finished {
            result: Outcome::Cancelled { .. },
        } => ExitCode::from(exit::INTERRUPTED),
        JobState::Finished {
            result: Outcome::Failed { reason, .. },
        } => {
            eprintln!("Job run {} failed: {reason}", run.id);
            ExitCode::from(exit::NO_OUTCOME)
        }
        JobState::Unknown { reason, .. } => {
            eprintln!(
                "Job run {} outcome is unknown: {reason}. An explicit retry requires --allow-unknown.",
                run.id
            );
            ExitCode::from(exit::NO_OUTCOME)
        }
        _ => {
            eprintln!("Job run {} has no terminal outcome", run.id);
            ExitCode::from(exit::NO_OUTCOME)
        }
    }
}

pub(crate) async fn removal(client: &Client, inspection: Inspection) -> Result<Inspection> {
    follow(client, inspection, |inspection| {
        Ok(inspection.workload.state == Lifecycle::Removed)
    })
    .await
}

pub(crate) async fn service(client: &Client, inspection: Inspection) -> Result<Inspection> {
    follow(client, inspection, |inspection| {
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
    done: impl Fn(&Inspection) -> Result<bool>,
) -> Result<Inspection> {
    let id = inspection.workload.id;
    let submission = inspection.submission.clone();
    let mut observed = wait::Observed::new(client, route::item(route::WORKLOADS, id), inspection);
    wait::until(
        TIMEOUT,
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

fn converged(inspection: &Inspection) -> Result<bool> {
    let workload = &inspection.workload;
    if let Some(selected) = &inspection.submission {
        let current = selected.generation == workload.generation
            && selected.template_generation == workload.template_generation
            && selected.revision == workload.revision
            && selected.replicas == workload.desired_replicas;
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
    use std::error::Error as StdError;

    use cell::{
        domain::{AttemptId, RequestId},
        host::StateLayout,
        store::ControllerStore,
    };

    use super::*;

    type TestResult = std::result::Result<(), Box<dyn StdError>>;

    #[test]
    fn test_pending_placement_identifies_the_original_run_and_tracks_changed_blockers() -> TestResult
    {
        let root = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&root.path().controller_db())?;
        let mut workload = store.deploy_workload(
            RequestId::new(),
            serde_json::from_value(serde_json::json!({
                "name":"pending", "kind":"job", "image":"fixture", "egress":"none"
            }))?,
        )?;
        let id = workload.job.ok_or("missing finite run")?;
        let mut run = store.find_job_run(&workload.id.to_string(), id)?;
        assert!(pending_placement(&run, &workload).is_none());
        workload.replicas[0].blocked = Some("worker CPU capacity is unavailable".into());
        let first = pending_placement(&run, &workload).ok_or("missing CPU diagnostic")?;
        for identity in [
            id.to_string(),
            workload.id.to_string(),
            workload.replicas[0].run_request.to_string(),
        ] {
            assert!(first.contains(&identity));
        }
        assert_eq!(pending_placement(&run, &workload), Some(first.clone()));
        workload.replicas[0].blocked =
            Some("no compatible online worker supports finite jobs".into());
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
