//! Declarative input stays in the client; the daemon receives normalized values.

use std::{
    fs::File,
    io::{self, Read, Write},
    path::Path,
    process::ExitCode,
    time::{Duration, Instant},
};

use cell::{
    client::Client,
    domain::{JobRunId, ObservedState, RequestId, RevisionId},
    job::{Outcome as JobOutcome, RetryRequest, Run as JobRun, State as JobState},
    workload::{
        DeployRequest, Inspection, Lifecycle, RemoveRequest, RevisionInspection, RollbackRequest,
        ScaleRequest, Spec, State, UpdatePhase, Workload,
    },
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Control local autoscaling and report application queue demand.
    Autoscale {
        #[command(subcommand)]
        command: crate::autoscale::Commands,
    },
    /// List the retained results of a finite job's operator-requested runs.
    Runs {
        target: String,
        #[arg(long)]
        json: bool,
    },
    /// Wait for a finite job result without launching another attempt.
    Wait {
        target: String,
        #[arg(long)]
        run: Option<JobRunId>,
        #[arg(long)]
        json: bool,
    },
    /// Explicitly run a completed or uncertain job again on its retained disk.
    Retry {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        allow_unknown: bool,
        #[arg(long, short = 'd')]
        detach: bool,
        #[arg(long)]
        json: bool,
    },
    /// List declarations, including failed and deleting workloads.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect the revision, acquisition progress, and bound instance.
    Inspect { target: String },
    /// List immutable definitions available for explicit rollback.
    Revisions {
        target: String,
        #[arg(long)]
        json: bool,
    },
    /// Launch a prior pinned revision as a new instance.
    Rollback {
        target: String,
        revision: RevisionId,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long, short = 'd')]
        detach: bool,
        #[arg(long)]
        json: bool,
    },
    /// Cancel acquisition or stop and remove the workload's instance. Named volumes remain.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
}

pub(super) fn read_spec(path: &Path) -> io::Result<Spec> {
    let mut bytes = Vec::new();
    File::open(path)?
        .take(64 * 1024 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > 64 * 1024 {
        return Err(io::Error::other("workload definition exceeds 64 KiB"));
    }
    let text = std::str::from_utf8(&bytes).map_err(io::Error::other)?;
    let spec: Spec = toml::from_str(text)
        .map_err(|error| io::Error::other(format!("{}: {error}", path.display())))?;
    spec.validate()?;
    Ok(spec)
}

pub(super) fn require_source(health: &serde_json::Value, spec: &Spec) -> io::Result<()> {
    let (capability, version) = match spec.kind {
        cell::workload::Kind::Job => ("template_job_version", cell::workload::TEMPLATE_JOB_VERSION),
        cell::workload::Kind::Service => (
            "template_service_version",
            cell::workload::TEMPLATE_SERVICE_VERSION,
        ),
    };
    if matches!(spec.source, cell::workload::Source::Template(_))
        && health.get(capability).and_then(serde_json::Value::as_u64) != Some(u64::from(version))
    {
        return Err(io::Error::other(
            "selected daemon does not support this template-backed workload kind",
        ));
    }
    Ok(())
}

pub async fn deploy(
    client: &Client,
    file: &Path,
    egress_policy: Option<&str>,
    detach: bool,
    request_id: Option<RequestId>,
    json: bool,
) -> io::Result<ExitCode> {
    let mut spec = read_spec(file)?;
    if let Some(selector) = egress_policy {
        spec.egress = crate::egress::selection(client, selector).await?;
    }
    if spec.http.is_some() {
        let health: serde_json::Value = client.get("/v1/health").await?;
        if health
            .get("http_publication_version")
            .and_then(serde_json::Value::as_u64)
            != Some(1)
        {
            return Err(io::Error::other(
                "selected daemon does not support local HTTP publications",
            ));
        }
    }
    if spec.autoscale.is_some() {
        crate::autoscale::require(client).await?;
    }
    if !spec.secret_environment.is_empty() {
        crate::secret::require_environment_support(client).await?;
    }
    let health: serde_json::Value = client.get("/v1/health").await?;
    require_source(&health, &spec)?;
    if spec.private_network.is_some()
        && health
            .get("private_network_version")
            .and_then(serde_json::Value::as_u64)
            != Some(u64::from(cell::private_network::VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support private networking",
        ));
    }
    if matches!(spec.placement, cell::workload::Placement::Cluster { .. })
        && spec.kind == cell::workload::Kind::Job
        && health
            .get("remote_job_version")
            .and_then(serde_json::Value::as_u64)
            != Some(u64::from(cell::job::REMOTE_VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support worker-placed finite jobs; upgrade the daemon",
        ));
    }
    if matches!(spec.placement, cell::workload::Placement::Cluster { .. })
        && health
            .get("workload_placement_version")
            .and_then(serde_json::Value::as_u64)
            != Some(u64::from(cell::workload::PLACEMENT_VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support cluster workload placement; upgrade the daemon",
        ));
    }
    if spec.kind == cell::workload::Kind::Job
        && health
            .get("job_version")
            .and_then(serde_json::Value::as_u64)
            != Some(u64::from(cell::job::VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support finite jobs; upgrade the daemon",
        ));
    }
    if health
        .get("workload_update_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(cell::workload::UPDATE_VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support revision-aware service deployment; upgrade the daemon",
        ));
    }
    if spec.readiness.is_some() {
        let health: serde_json::Value = client.get("/v1/health").await?;
        if health
            .get("readiness_version")
            .and_then(serde_json::Value::as_u64)
            != Some(u64::from(cell_protocol::readiness::VERSION))
        {
            return Err(io::Error::other(
                "selected daemon does not support readiness; upgrade the daemon",
            ));
        }
    }
    let request_id = request_id.unwrap_or_default();
    if !json {
        eprintln!("Deploy request: {request_id}");
    }
    let inspection: Inspection = client
        .post("/v1/workloads", &DeployRequest { request_id, spec })
        .await?;
    if inspection.job_submission.is_some() {
        return job_submission(client, inspection, detach, json).await;
    }
    let inspection = if detach {
        inspection
    } else {
        wait(client, inspection, false).await?
    };
    display(&inspection, json)?;
    Ok(ExitCode::SUCCESS)
}

pub async fn scale(
    client: &Client,
    target: &str,
    replicas: u16,
    detach: bool,
    request_id: Option<RequestId>,
    json: bool,
) -> io::Result<ExitCode> {
    compatible(client).await?;
    if replicas > cell::workload::MAX_REPLICAS {
        return Err(io::Error::other("service replicas must be 0..16"));
    }
    let request_id = request_id.unwrap_or_default();
    if !json {
        eprintln!("Scale request: {request_id}");
    }
    let inspection: Inspection = client
        .post(
            &format!("{}/scale", path(target)?),
            &ScaleRequest {
                request_id,
                replicas,
            },
        )
        .await?;
    let inspection = if detach {
        inspection
    } else {
        wait(client, inspection, false).await?
    };
    display(&inspection, json)?;
    Ok(ExitCode::SUCCESS)
}

async fn compatible(client: &Client) -> io::Result<()> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("workload_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(cell::workload::VERSION))
    {
        return Err(io::Error::other(
            "selected daemon has an incompatible workload protocol; upgrade the client and daemon together",
        ));
    }
    Ok(())
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    compatible(client).await?;
    let result = match command {
        Commands::Autoscale { command } => {
            crate::autoscale::execute(client, command).await?;
            Ok(())
        }
        Commands::Runs { target, json } => {
            let runs: Vec<JobRun> = client.get(&format!("{}/runs", path(&target)?)).await?;
            if json {
                return super::print_json(&runs).map(|()| ExitCode::SUCCESS);
            }
            writeln!(crate::output::stdout(), "RUN\tATTEMPTS\tSTATE")?;
            for run in runs {
                writeln!(
                    crate::output::stdout(),
                    "{}\t{}\t{}",
                    run.id,
                    run.attempts,
                    job_state_name(&run.state)
                )?;
            }
            Ok(())
        }
        Commands::Wait { target, run, json } => {
            let inspection: Inspection = client.get(&path(&target)?).await?;
            let id = run
                .or(inspection.workload.job)
                .ok_or_else(|| io::Error::other("workload is a service, not a finite job"))?;
            let result = wait_job(client, &inspection.workload.id.to_string(), id).await?;
            show_job(&result, json)?;
            return job_exit(&result);
        }
        Commands::Retry {
            target,
            request_id,
            allow_unknown,
            detach,
            json,
        } => {
            let request_id = request_id.unwrap_or_default();
            if !json {
                eprintln!("Job retry request: {request_id}");
            }
            let inspection: Inspection = client
                .post(
                    &format!("{}/retry", path(&target)?),
                    &RetryRequest {
                        request_id,
                        allow_unknown,
                    },
                )
                .await?;
            return job_submission(client, inspection, detach, json).await;
        }
        Commands::Revisions { target, json } => {
            let values: Vec<RevisionInspection> =
                client.get(&format!("{}/revisions", path(&target)?)).await?;
            if json {
                return super::print_json(&values).map(|()| ExitCode::SUCCESS);
            }
            writeln!(crate::output::stdout(), "REVISION\tSOURCE\tPINNED_TEMPLATE")?;
            for value in values {
                let pinned = match value.source.state {
                    cell::workload::AcquisitionState::Ready {
                        template: Some(id), ..
                    } => id.to_string(),
                    _ => "-".into(),
                };
                writeln!(
                    crate::output::stdout(),
                    "{}\t{}\t{}",
                    value.revision.id,
                    value.revision.spec.source,
                    pinned,
                )?;
            }
            Ok(())
        }
        Commands::Rollback {
            target,
            revision,
            request_id,
            detach,
            json,
        } => {
            let request_id = request_id.unwrap_or_default();
            if !json {
                eprintln!("Rollback request: {request_id}");
            }
            let inspection: Inspection = client
                .post(
                    &format!("{}/rollback", path(&target)?),
                    &RollbackRequest {
                        request_id,
                        revision,
                    },
                )
                .await?;
            let inspection = if detach {
                inspection
            } else {
                wait(client, inspection, false).await?
            };
            display(&inspection, json)
        }
        Commands::Ls { json } => {
            let workloads: Vec<Workload> = client.get("/v1/workloads").await?;
            if json {
                return super::print_json(&workloads).map(|()| ExitCode::SUCCESS);
            }
            writeln!(crate::output::stdout(), "NAME\tID\tREVISION\tSTATE")?;
            for workload in workloads {
                writeln!(
                    crate::output::stdout(),
                    "{}\t{}\t{}\t{}",
                    workload.name,
                    workload.id,
                    workload.revision,
                    workload_state_name(&workload)
                )?;
            }
            Ok(())
        }
        Commands::Inspect { target } => {
            let inspection: Inspection = client.get(&path(&target)?).await?;
            super::print_json(&inspection)
        }
        Commands::Rm {
            target,
            request_id,
            json,
        } => {
            let request_id = request_id.unwrap_or_default();
            if !json {
                eprintln!("Workload removal request: {request_id}");
            }
            let inspection: Inspection = client
                .post(
                    &format!("{}/remove", path(&target)?),
                    &RemoveRequest { request_id },
                )
                .await?;
            display(&wait(client, inspection, true).await?, json)
        }
    };
    result.map(|()| ExitCode::SUCCESS)
}

async fn job_submission(
    client: &Client,
    mut inspection: Inspection,
    detach: bool,
    json: bool,
) -> io::Result<ExitCode> {
    let selected = inspection
        .job_submission
        .as_ref()
        .ok_or_else(|| io::Error::other("daemon omitted the finite job submission identity"))?;
    if detach {
        display(&inspection, json)?;
        return Ok(ExitCode::SUCCESS);
    }
    let result = wait_job(client, &inspection.workload.id.to_string(), selected.id).await?;
    inspection = client
        .get(&format!("/v1/workloads/{}", inspection.workload.id))
        .await?;
    inspection.job_submission = Some(result.clone());
    display(&inspection, json)?;
    job_exit(&result)
}

async fn wait_job(client: &Client, target: &str, id: JobRunId) -> io::Result<JobRun> {
    let deadline = Instant::now() + Duration::from_secs(300);
    let mut previous = None;
    loop {
        let run: JobRun = client.get(&format!("{}/runs/{id}", path(target)?)).await?;
        if matches!(
            run.state,
            JobState::Finished { .. } | JobState::Unknown { .. }
        ) {
            return Ok(run);
        }
        if matches!(run.state, JobState::Pending | JobState::Preparing { .. }) {
            let inspection: Inspection = client.get(&path(target)?).await?;
            if let JobState::Preparing { attempt } = &run.state
                && let Some(instance) = &inspection.instance
                && instance.attempt == *attempt
            {
                crate::instances::report_pending(instance, &mut previous);
            } else if let Some(message) = pending_placement(&run, &inspection.workload)
                && previous.as_ref() != Some(&message)
            {
                eprintln!("{message}");
                previous = Some(message);
            }
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "job run {id} is still pending; use workload wait --run {id} to observe it"
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn pending_placement(run: &JobRun, workload: &Workload) -> Option<String> {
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

fn job_exit(run: &JobRun) -> io::Result<ExitCode> {
    match &run.state {
        JobState::Finished {
            result: JobOutcome::Exited { outcome, .. },
        } => Ok(super::exit_code(*outcome)),
        JobState::Finished {
            result: JobOutcome::TimedOut { .. },
        } => Ok(ExitCode::from(124)),
        JobState::Finished {
            result: JobOutcome::Cancelled { .. },
        } => Ok(ExitCode::from(130)),
        JobState::Finished {
            result: JobOutcome::Failed { reason, .. },
        } => {
            eprintln!("Job run {} failed: {reason}", run.id);
            Ok(ExitCode::from(125))
        }
        JobState::Unknown { reason, .. } => {
            eprintln!(
                "Job run {} outcome is unknown: {reason}. An explicit retry requires --allow-unknown.",
                run.id
            );
            Ok(ExitCode::from(125))
        }
        _ => Err(io::Error::other("job result is not terminal")),
    }
}

fn show_job(run: &JobRun, json: bool) -> io::Result<()> {
    if json {
        return super::print_json(run);
    }
    writeln!(
        crate::output::stdout(),
        "job-run\t{}\t{}\tattempts={}",
        run.id,
        job_state_name(&run.state),
        run.attempts
    )
}

fn job_state_name(state: &JobState) -> &'static str {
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
                JobOutcome::Exited {
                    outcome: cell_protocol::ExitOutcome::Code(0),
                    ..
                },
        } => "succeeded",
        JobState::Finished {
            result: JobOutcome::TimedOut { .. },
        } => "timed-out",
        JobState::Finished {
            result: JobOutcome::Cancelled { .. },
        } => "cancelled",
        JobState::Finished { .. } => "failed",
    }
}

fn path(target: &str) -> io::Result<String> {
    if target.is_empty()
        || target.len() > 63
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte))
    {
        return Err(io::Error::other(
            "workload selector requires a name or UUID",
        ));
    }
    Ok(format!("/v1/workloads/{target}"))
}

async fn wait(
    client: &Client,
    mut inspection: Inspection,
    removing: bool,
) -> io::Result<Inspection> {
    let deadline = Instant::now() + Duration::from_secs(300);
    let submission = inspection.submission.clone();
    loop {
        if inspection.workload.state == Lifecycle::Removed {
            return Ok(inspection);
        }
        if !removing && inspection.workload.state == Lifecycle::Deleting {
            return Err(io::Error::other("workload removal is in progress"));
        }
        if !removing {
            if let Some(selected) = &submission {
                let current = selected.generation == inspection.workload.generation
                    && selected.template_generation == inspection.workload.template_generation
                    && selected.revision == inspection.workload.revision
                    && selected.replicas == inspection.workload.desired_replicas;
                if !current {
                    inspection.submission = submission;
                    return Ok(inspection);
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
            let mut pending = active != usize::from(inspection.workload.desired_replicas)
                || inspection.workload.desired_replicas > 0
                    && inspection
                        .publication
                        .as_ref()
                        .is_some_and(|publication| !publication.bound);
            for entry in &inspection.replicas {
                if matches!(
                    entry.replica.state,
                    State::Retiring { .. } | State::Deleting { .. }
                ) {
                    pending = true;
                    continue;
                }
                if let Some(rollout) = &entry.replica.rollout
                    && rollout.generation == inspection.workload.template_generation
                {
                    match &rollout.phase {
                        UpdatePhase::Failed { reason } => {
                            return Err(io::Error::other(format!("rollout failed: {reason}")));
                        }
                        UpdatePhase::Succeeded => {}
                        _ => {
                            pending = true;
                            continue;
                        }
                    }
                }
                match &entry.replica.state {
                    State::Pending => pending = true,
                    State::Failed { reason } => {
                        return Err(io::Error::other(format!(
                            "replica {} failed: {reason}",
                            entry.replica.id
                        )));
                    }
                    State::Bound { .. } => {
                        if entry.replica.generation != inspection.workload.template_generation {
                            pending = true;
                        }
                        match entry.instance.as_ref().map(|instance| &instance.observed) {
                            None | Some(ObservedState::Pending { .. }) => pending = true,
                            Some(ObservedState::Running {
                                application_ready: false,
                                ..
                            }) if entry.instance.as_ref().is_some_and(|instance| {
                                instance.spec.process.readiness.is_some()
                            }) =>
                            {
                                pending = true
                            }
                            Some(
                                ObservedState::Failed { reason, .. }
                                | ObservedState::Unknown { reason },
                            ) => {
                                return Err(io::Error::other(format!(
                                    "replica {} launch: {reason}",
                                    entry.replica.id
                                )));
                            }
                            _ => {}
                        }
                    }
                    State::Retiring { .. } | State::Deleting { .. } => pending = true,
                    State::Removed => {}
                }
            }
            if !pending {
                return Ok(inspection);
            }
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "workload {} is still pending; inspect it or retry with the same --request-id",
                    inspection.workload.id
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        inspection = client
            .get(&format!("/v1/workloads/{}", inspection.workload.id))
            .await?;
        inspection.submission = submission.clone();
    }
}

fn display(inspection: &Inspection, json: bool) -> io::Result<()> {
    if json {
        return super::print_json(inspection);
    }
    writeln!(
        crate::output::stdout(),
        "{}\t{}\t{}",
        inspection.workload.name,
        inspection.workload.id,
        workload_state_name(&inspection.workload)
    )?;
    if let Some(http) = inspection
        .publication
        .as_ref()
        .and_then(|publication| publication.http.as_ref())
    {
        writeln!(
            crate::output::stdout(),
            "http\twaiting={}\tactive={}\taccepting={}\tpolicy_generation={}",
            http.waiting,
            http.active.values().sum::<u32>(),
            http.accepting,
            http.policy_generation
        )?;
    }
    if let Some(autoscale) = &inspection.autoscale {
        if let Some(lifecycle) = &autoscale.http_lifecycle {
            writeln!(
                crate::output::stdout(),
                "http_lifecycle\t{}",
                serde_json::to_string(lifecycle).map_err(io::Error::other)?
            )?;
        }
        writeln!(
            crate::output::stdout(),
            "autoscale\t{}",
            serde_json::to_string(&autoscale.control.progress).map_err(io::Error::other)?
        )?;
    }
    for entry in &inspection.replicas {
        writeln!(
            crate::output::stdout(),
            "replica\t{}\t{}",
            entry.replica.id,
            state_name(&entry.replica.state)
        )?;
        if let Some(instance) = &entry.instance {
            writeln!(
                crate::output::stdout(),
                "instance\t{}\treplica={}\trevision={}",
                instance.id,
                entry.replica.id,
                entry.replica.revision
            )?;
        }
        if let Some(reason) = &entry.replica.blocked {
            writeln!(
                crate::output::stdout(),
                "blocked\t{}\t{}",
                entry.replica.id,
                reason
            )?;
        }
    }
    if let Some(run) = inspection
        .job_submission
        .as_ref()
        .or(inspection.job.as_ref())
    {
        show_job(run, false)?;
    }
    if let Some(selected) = &inspection.submission {
        writeln!(
            crate::output::stdout(),
            "requested-revision\t{}",
            selected.revision
        )?;
        writeln!(
            crate::output::stdout(),
            "desired-revision\t{}",
            inspection.workload.revision
        )?;
    }
    Ok(())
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pending_placement_identifies_the_original_run_and_tracks_changed_blockers()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = tempfile::tempdir()?;
        let mut store = cell::store::ControllerStore::open(&root.path().join("controller.db"))?;
        let mut workload = store.deploy_workload(
            RequestId::new(),
            serde_json::from_value(serde_json::json!({
                "name":"pending", "kind":"job", "image":"fixture", "egress":"none"
            }))?,
        )?;
        let id = workload.job.ok_or("missing finite run")?;
        let mut run = store.job_run(&workload.id.to_string(), id)?;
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
            attempt: cell::domain::AttemptId::new(),
        };
        assert!(pending_placement(&run, &workload).is_none());
        Ok(())
    }

    #[test]
    fn replica_counts_are_outside_template_equality_and_flat_parsing_remains_strict()
    -> Result<(), Box<dyn std::error::Error>> {
        let first: Spec =
            serde_json::from_str(r#"{"name":"web","kind":"service","image":"app","replicas":3}"#)?;
        let second: Spec = toml::from_str("name='web'\nkind='service'\nimage='app'\nreplicas=0")?;
        assert_eq!(first.template, second.template);
        assert_ne!(first, second);
        first.validate()?;
        second.validate()?;
        for input in [
            r#"{"name":"web","kind":"service","image":"app","replicas":3,"unknown":true}"#,
            r#"{"name":"web","kind":"service","name":"other","image":"app"}"#,
            r#"{"name":"web","kind":"service","image":"app","replicas":3,"replicas":0}"#,
        ] {
            assert!(
                serde_json::from_str::<Spec>(input).is_err(),
                "accepted {input}"
            );
        }
        assert!(
            toml::from_str::<Spec>(
                "name='web'\nkind='service'\nimage='app'\nreplicas=3\nunknown=true"
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn definitions_normalize_defaults_quantities_and_port_spellings()
    -> Result<(), Box<dyn std::error::Error>> {
        let first: Spec = toml::from_str(
            "name='web'\nkind='service'\nimage='hello'\npublish=['8080:80']\n[resources]\nmemory='1GiB'",
        )?;
        let other: Spec = toml::from_str(
            "image='hello'\nkind='service'\nname='web'\nreplicas=1\nrestart='never'\negress='public'\npublish=['127.0.0.1:8080:80/tcp']\n[resources]\ncpu=1\nmemory='1024MiB'\nwritable='2048MiB'",
        )?;
        assert_eq!(first, other);
        Ok(())
    }

    #[test]
    fn unsupported_fields_policies_kinds_and_resource_values_fail_before_submission()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("workload.toml");
        for suffix in [
            "replicas=17",
            "restart='always'",
            "unknown=true",
            "[resources]\ncpus=1",
            "[resources]\nmemory='1MB'",
            "[resources]\nmemory='32MiB'",
        ] {
            std::fs::write(
                &path,
                format!("name='web'\nkind='service'\nimage='hello'\n{suffix}"),
            )?;
            assert!(read_spec(&path).is_err(), "accepted {suffix}");
        }
        std::fs::write(&path, "name='web'\nkind='unsupported'\nimage='hello'")?;
        assert!(read_spec(&path).is_err());
        std::fs::write(
            &path,
            "name='batch'\nkind='job'\nimage='hello'\n[job]\nretry='on-failure'\nmax_attempts=3",
        )?;
        assert_eq!(read_spec(&path)?.kind, cell::workload::Kind::Job);
        Ok(())
    }
}
