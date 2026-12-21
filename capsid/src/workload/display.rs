use std::{
    fmt::Display,
    io::{self, Write},
    path::Path,
};

use capsid_error::Result;
use capsid_model::{
    Instance, Name, RevisionId,
    autoscale::Status,
    job::{Outcome, Run, State as JobState},
    placement::Blocked,
    workload::{
        AcquisitionState, Action, Change, DeployPlan, Inspection, Lifecycle, RevisionInspection,
        State, UpdatePhase, UpdateSettings, UpdateState, UpdateStatus, UpdateStrategy, Workload,
    },
};
use capsid_protocol::ExitOutcome;

use crate::output::{Output, Table};

pub(crate) const WORKLOAD_COLUMNS: &str = "NAME\tID\tREVISION\tSTATE\tSYSTEM";

pub(crate) fn workload(inspection: &Inspection, output: Output) -> Result<()> {
    output.show(inspection, |out| describe(out, inspection))?;
    Ok(())
}

pub(crate) fn plan(plan: &DeployPlan, file: &Path, output: Output) -> Result<()> {
    output.show(plan, |out| describe_plan(out, plan, file))?;
    Ok(())
}

fn describe_plan(out: &mut impl Write, plan: &DeployPlan, file: &Path) -> io::Result<()> {
    let action = match plan.action {
        Action::Create => "create",
        Action::Update => "update",
        Action::Scale => "scale",
        Action::Unchanged => "unchanged",
    };
    let generation = plan
        .generation
        .map_or_else(|| "new".to_owned(), |generation| generation.to_string());
    writeln!(
        out,
        "{}\t{action}\tgeneration={generation}\treplicas={}->{}\t{}",
        plan.name,
        plan.replicas_before,
        plan.replicas_after,
        update_settings(&plan.update)
    )?;
    for path in &plan.changes {
        writeln!(out, "change\t{path}")?;
    }

    for warning in &plan.warnings {
        writeln!(out, "warning\t{warning}")?;
    }

    for outcome in &plan.admission {
        writeln!(out, "admission\t{outcome}")?;
    }

    // An update replaces its canaries first, in this order.
    let mut canaries = usize::from(plan.update.canary);
    for replica in &plan.replicas {
        let change = match replica.change {
            Change::Keep => "keep",
            Change::Launch => "launch",
            Change::Replace if canaries > 0 => {
                canaries -= 1;
                "replace\tcanary"
            }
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

        if !replica.preempts.is_empty() {
            let victims: Vec<String> = replica.preempts.iter().map(ToString::to_string).collect();
            write!(out, "\tpreempts={}", victims.join(","))?;
        }

        writeln!(out)?;
        if let Some(blocked) = &replica.blocked {
            describe_blocked(out, replica.ordinal, blocked)?;
        }
    }

    if plan.image_unresolved {
        writeln!(out, "image\tresolved when deployed")?;
    }

    writeln!(
        out,
        "apply\tcapsid deploy --expect {generation} {}",
        file.display()
    )
}

// The current update: its revision and state, then why it failed or what
// it reverts.
fn describe_update(
    out: &mut impl Write,
    status: &UpdateStatus,
    healthy: Option<RevisionId>,
) -> io::Result<()> {
    write!(
        out,
        "update\t{}\trevision={}\tupdated={}",
        status.state.kind().as_str(),
        status.revision,
        status.updated
    )?;
    if let Some(healthy) = healthy {
        write!(out, "\thealthy={healthy}")?;
    }

    if status.promoted {
        write!(out, "\tpromoted")?;
    }

    if let Some(split) = status.split() {
        write!(out, "\ttraffic={}%", split.percent)?;
    }

    writeln!(out)?;
    match &status.state {
        UpdateState::Failed { reason } => writeln!(out, "update_failed\t{reason}")?,
        UpdateState::Reverting { reason, revision } => {
            writeln!(out, "update_failed\t{reason}")?;
            writeln!(out, "reverting_to\t{revision}")?;
        }
        _ => {}
    }

    if let Some(revert) = &status.reverts {
        writeln!(out, "reverts\t{}\t{}", revert.revision, revert.reason)?;
    }
    Ok(())
}

// The update settings, leaving out those at their defaults.
fn update_settings(settings: &UpdateSettings) -> String {
    let strategy = match settings.strategy {
        UpdateStrategy::Rolling => "rolling",
        UpdateStrategy::StopBeforeStart => "stop_before_start",
    };
    let mut fields = vec![format!("strategy={strategy}")];
    if settings.max_parallel > 1 {
        fields.push(format!("max_parallel={}", settings.max_parallel));
    }

    if settings.canary > 0 {
        fields.push(format!("canary={}", settings.canary));
    }

    if let Some(percent) = settings.canary_traffic {
        fields.push(format!("canary_traffic={percent}"));
    }

    if settings.min_healthy_ms > 0 {
        fields.push(format!("min_healthy_ms={}", settings.min_healthy_ms));
    }

    if settings.progress_deadline_ms > 0 {
        fields.push(format!(
            "progress_deadline_ms={}",
            settings.progress_deadline_ms
        ));
    }

    if settings.auto_revert {
        fields.push("auto_revert".to_owned());
    }
    fields.join("\t")
}

// Why a replica waits, then each worker that refused it.
fn describe_blocked(
    out: &mut impl Write,
    replica: impl Display,
    blocked: &Blocked,
) -> io::Result<()> {
    writeln!(out, "blocked\t{replica}\t{}", blocked.reason)?;
    for worker in &blocked.workers {
        writeln!(out, "refused\t{replica}\tworker={}\t{worker}", worker.node)?;
    }
    Ok(())
}

pub(crate) fn job(run: &Run, output: Output) -> Result<()> {
    output.show(run, |out| describe_job(out, run))?;
    Ok(())
}

// Rows under `WORKLOAD_COLUMNS`.
pub(crate) fn workload_rows(table: &mut Table, workloads: &[Workload]) {
    for workload in workloads {
        table.project_row(
            workload.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                workload.name,
                workload.id,
                workload.revision,
                workload_state_name(workload),
                if workload.system { "yes" } else { "-" }
            ),
        );
    }
}

pub(crate) fn revisions(revisions: &[RevisionInspection]) -> Table {
    let mut table = Table::new("REVISION\tIMAGE\tMANIFEST");
    for value in revisions {
        let manifest = match &value.source.state {
            AcquisitionState::Ready { manifest, .. } => manifest.to_string(),
            _ => "-".into(),
        };
        table.row(format_args!(
            "{}\t{}\t{}",
            value.revision.id, value.revision.spec.launch.image, manifest,
        ));
    }
    table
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

    if let Some(status) = &inspection.workload.update_status {
        describe_update(out, status, inspection.workload.healthy)?;
    }

    if let Some(publication) = &inspection.publication {
        writeln!(
            out,
            "connections\twaiting={}\tactive={}",
            publication.waiting,
            publication.connections.values().sum::<u32>(),
        )?;
    }

    if let Some(allowance) = &inspection.disruption {
        writeln!(
            out,
            "disruption\t{}\tready={}\trequired={}\tallowed={}",
            allowance.budget,
            allowance.ready,
            allowance.required,
            allowance.spare()
        )?;
    }

    if let Some(autoscale) = &inspection.autoscale {
        if let Some(lifecycle) = &autoscale.http_lifecycle {
            writeln!(out, "http_lifecycle\t{lifecycle}")?;
        }

        if let Some(status) = &autoscale.status {
            describe_scaling(out, status)?;
        }
    }

    if !inspection.revision.spec.actions.is_empty() {
        let names: Vec<&str> = inspection
            .revision
            .spec
            .actions
            .keys()
            .map(Name::as_str)
            .collect();
        writeln!(out, "actions\t{}", names.join(","))?;
    }

    for entry in &inspection.replicas {
        let asleep = entry.instance.as_ref().is_some_and(Instance::asleep);
        write!(
            out,
            "replica\t{}\t{}",
            entry.replica.id,
            if asleep {
                "sleeping"
            } else {
                entry.replica.state.kind().as_str()
            }
        )?;
        match entry.replica.node {
            Some(node) => writeln!(out, "\tworker={node}")?,
            None => writeln!(out)?,
        }

        if let Some(instance) = &entry.instance {
            writeln!(
                out,
                "instance\t{}\treplica={}\trevision={}",
                instance.id, entry.replica.id, entry.replica.revision
            )?;
            if let Some(handover) = &instance.handover {
                writeln!(
                    out,
                    "handover\t{}\treason={}\tdeadline={}\tanswered={}",
                    entry.replica.id,
                    handover.reason,
                    handover.deadline.timestamp(),
                    handover.answered
                )?;
            }
        }
        if let Some(blocked) = &entry.replica.blocked {
            describe_blocked(out, entry.replica.id, blocked)?;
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
        return if workload.system {
            "no-workers"
        } else {
            "scaled-to-zero"
        };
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

fn describe_scaling(out: &mut dyn Write, status: &Status) -> io::Result<()> {
    writeln!(out, "autoscale\t{}", status.progress)?;
    if let (Some(measured), Some(target)) = (&status.measured, status.target) {
        write!(
            out,
            "load\twaiting={}\tactive={}",
            measured.waiting, measured.active
        )?;
        if let Some(percent) = measured.cpu_percent {
            write!(out, "\tcpu={percent}%")?;
        }

        writeln!(out, "\ttarget={target}")?;
    }

    for reporter in &status.missing {
        writeln!(out, "no_report\t{reporter}")?;
    }
    Ok(())
}
