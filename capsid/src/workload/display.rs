use std::{
    io::{self, Write},
    path::Path,
};

use capsid_error::Result;
use capsid_model::{
    job::{Outcome, Run, State as JobState},
    workload::{
        AcquisitionState, Action, Change, DeployPlan, Inspection, Lifecycle, RevisionInspection,
        State, UpdatePhase, UpdateStrategy, Workload,
    },
};
use capsid_protocol::ExitOutcome;

use crate::{output, project::ProjectNames};

pub(crate) fn workload(inspection: &Inspection, json: bool) -> Result<()> {
    output::show(json, inspection, |out| describe(out, inspection))?;
    Ok(())
}

pub(crate) fn plan(plan: &DeployPlan, file: &Path, json: bool) -> Result<()> {
    output::show(json, plan, |out| describe_plan(out, plan, file))?;
    Ok(())
}

fn describe_plan(out: &mut impl Write, plan: &DeployPlan, file: &Path) -> io::Result<()> {
    let action = match plan.action {
        Action::Create => "create",
        Action::Update => "update",
        Action::Scale => "scale",
        Action::Unchanged => "unchanged",
    };
    let strategy = match plan.strategy {
        UpdateStrategy::Rolling => "rolling",
        UpdateStrategy::StopBeforeStart => "stop-before-start",
    };
    let generation = plan
        .generation
        .map_or_else(|| "new".to_owned(), |generation| generation.to_string());
    writeln!(
        out,
        "{}\t{action}\tgeneration={generation}\treplicas={}->{}\tstrategy={strategy}",
        plan.name, plan.replicas_before, plan.replicas_after
    )?;
    for path in &plan.changes {
        writeln!(out, "change\t{path}")?;
    }

    for replica in &plan.replicas {
        let change = match replica.change {
            Change::Keep => "keep",
            Change::Launch => "launch",
            Change::Replace => "replace",
            Change::Retire => "retire",
        };
        write!(out, "replica\t{}\t{change}", replica.ordinal)?;
        if let Some(instance) = replica.instance {
            write!(out, "\tinstance={instance}")?;
        }

        if let Some(worker) = replica.worker {
            write!(out, "\tworker={worker}")?;
        }

        writeln!(out)?;
        if let Some(blocked) = &replica.blocked {
            writeln!(out, "blocked\t{}\t{}", replica.ordinal, blocked.reason)?;
            for worker in &blocked.workers {
                writeln!(
                    out,
                    "refused\t{}\tworker={}\t{}",
                    replica.ordinal, worker.node, worker.rejection
                )?;
            }
        }
    }

    if plan.image_unresolved {
        writeln!(out, "image\tresolved when deployed")?;
    }

    let expect = plan
        .generation
        .map_or_else(|| "new".to_owned(), |generation| generation.to_string());
    writeln!(
        out,
        "apply\tcapsid deploy --expect {expect} {}",
        file.display()
    )
}

pub(crate) fn job(run: &Run, json: bool) -> Result<()> {
    output::show(json, run, |out| describe_job(out, run))?;
    Ok(())
}

pub(crate) fn workloads(
    out: &mut impl Write,
    workloads: &[Workload],
    projects: Option<&ProjectNames>,
) -> io::Result<()> {
    writeln!(
        out,
        "{}NAME\tID\tREVISION\tSTATE",
        ProjectNames::header(projects)
    )?;
    for workload in workloads {
        writeln!(
            out,
            "{}{}\t{}\t{}\t{}",
            ProjectNames::cell(projects, workload.project),
            workload.name,
            workload.id,
            workload.revision,
            workload_state_name(workload)
        )?;
    }
    Ok(())
}

pub(crate) fn revisions(out: &mut impl Write, revisions: &[RevisionInspection]) -> io::Result<()> {
    writeln!(out, "REVISION\tSOURCE\tPINNED_TEMPLATE")?;
    for value in revisions {
        let pinned = match value.source.state {
            AcquisitionState::Ready {
                template: Some(id), ..
            } => id.to_string(),
            _ => "-".into(),
        };
        writeln!(
            out,
            "{}\t{}\t{}",
            value.revision.id, value.revision.spec.launch.source, pinned,
        )?;
    }
    Ok(())
}

fn describe(out: &mut impl Write, inspection: &Inspection) -> io::Result<()> {
    writeln!(
        out,
        "{}\t{}\t{}",
        inspection.workload.name,
        inspection.workload.id,
        workload_state_name(&inspection.workload)
    )?;
    if let Some(job) = &inspection.revision.spec.job
        && let Some(pattern) = &job.schedule
        && let Some(state) = &inspection.workload.schedule
    {
        let next = state
            .next_slot
            .map_or_else(|| "-".to_owned(), |slot| slot.as_ms().to_string());
        writeln!(
            out,
            "schedule	{pattern}	timezone={}	last_slot_ms={}	next_slot_ms={next}	started={}	skipped={}	pending={}",
            job.timezone.as_deref().unwrap_or("UTC"),
            state.last_slot.as_ms(),
            state.started,
            state.skipped,
            state.pending,
        )?;
        if let Some(blocked) = &state.blocked {
            writeln!(out, "schedule_blocked	{blocked}")?;
        }
    }

    if let Some(http) = inspection
        .publication
        .as_ref()
        .and_then(|publication| publication.http.as_ref())
    {
        writeln!(
            out,
            "http\twaiting={}\tactive={}\taccepting={}\tpolicy_generation={}",
            http.waiting,
            http.active.values().sum::<u32>(),
            http.accepting,
            http.policy_generation
        )?;
    }

    if let Some(autoscale) = &inspection.autoscale {
        if let Some(lifecycle) = &autoscale.http_lifecycle {
            writeln!(out, "http_lifecycle\t{lifecycle}")?;
        }

        writeln!(out, "autoscale\t{}", autoscale.control.progress)?;
    }

    for entry in &inspection.replicas {
        writeln!(
            out,
            "replica\t{}\t{}",
            entry.replica.id,
            state_name(&entry.replica.state)
        )?;
        if let Some(instance) = &entry.instance {
            writeln!(
                out,
                "instance\t{}\treplica={}\trevision={}",
                instance.id, entry.replica.id, entry.replica.revision
            )?;
        }
        if let Some(blocked) = &entry.replica.blocked {
            writeln!(out, "blocked\t{}\t{}", entry.replica.id, blocked.reason)?;
            for worker in &blocked.workers {
                writeln!(
                    out,
                    "refused\t{}\tworker={}\t{}",
                    entry.replica.id, worker.node, worker.rejection
                )?;
            }
        }
    }

    if let Some(run) = inspection
        .job_submission
        .as_ref()
        .or(inspection.job.as_ref())
    {
        describe_job(out, run)?;
    }

    if let Some(selected) = &inspection.submission {
        writeln!(out, "requested-revision\t{}", selected.revision)?;
        writeln!(out, "desired-revision\t{}", inspection.workload.revision)?;
    }
    Ok(())
}

fn describe_job(out: &mut impl Write, run: &Run) -> io::Result<()> {
    writeln!(
        out,
        "job-run\t{}\t{}\tattempts={}",
        run.id,
        job_state_name(&run.state),
        run.attempts
    )
}

pub(crate) fn job_state_name(state: &JobState) -> &'static str {
    match state {
        JobState::Pending => "pending",
        JobState::Preparing { .. } => "preparing",
        JobState::Watching { .. } => "running",
        JobState::Stopping {
            timed_out: true, ..
        } => "timing-out",
        JobState::Stopping { .. } => "stopping",
        JobState::Retrying {
            blocked: Some(_), ..
        } => "retry-blocked",
        JobState::Retrying { .. } => "retrying",
        JobState::Unknown { .. } => "unknown",
        JobState::Finished {
            result:
                Outcome::Exited {
                    outcome: ExitOutcome::Code(0),
                    ..
                },
        } => "succeeded",
        JobState::Finished {
            result: Outcome::TimedOut { .. },
        } => "timed-out",
        JobState::Finished {
            result: Outcome::Cancelled { .. },
        } => "cancelled",
        JobState::Finished { .. } => "failed",
    }
}

fn workload_state_name(workload: &Workload) -> &'static str {
    match workload.state {
        Lifecycle::Removed => return "removed",
        Lifecycle::Deleting => return "deleting",
        Lifecycle::Active => {}
    }

    if workload
        .replicas
        .iter()
        .any(|replica| matches!(replica.state, State::Retiring { .. }))
    {
        return "scaling-down";
    }

    if workload.desired_replicas == 0 {
        return "scaled-to-zero";
    }

    for replica in &workload.replicas {
        if let Some(rollout) = &replica.rollout {
            match &rollout.phase {
                UpdatePhase::Preparing { blocked: Some(_) } => return "update-blocked",
                UpdatePhase::Preparing { .. } | UpdatePhase::Starting { .. } => return "updating",
                UpdatePhase::Switching => return "switching",
                UpdatePhase::Draining { .. } => return "draining",
                UpdatePhase::Retiring => return "retiring",
                UpdatePhase::Aborting { .. } | UpdatePhase::Failed { .. } => return "update-failed",
                UpdatePhase::Succeeded => {}
            }
        }
    }
    if workload
        .replicas
        .iter()
        .any(|replica| matches!(replica.state, State::Failed { .. }))
    {
        "failed"
    } else if workload
        .replicas
        .iter()
        .any(|replica| matches!(replica.state, State::Pending))
    {
        "pending"
    } else if workload
        .replicas
        .iter()
        .all(|replica| matches!(replica.state, State::Bound { .. }))
    {
        "bound"
    } else {
        "active"
    }
}

fn state_name(state: &State) -> &'static str {
    match state {
        State::Pending => "pending",
        State::Bound { .. } => "bound",
        State::Failed { .. } => "failed",
        State::Retiring { .. } => "retiring",
        State::Deleting { .. } => "deleting",
        State::Removed => "removed",
    }
}
