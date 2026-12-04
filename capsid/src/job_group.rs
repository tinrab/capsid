use std::{
    io::{self, Write},
    num::NonZeroU16,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, RequestId, Validate,
    api::route,
    job::group::{CreateRequest, Group, Inspection, Progress, Spec, SubmitRequest},
    workload::Inspection as WorkloadInspection,
};
use capsid_workload::read_definition;
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    exit, output,
    project::{self, ProjectNames},
    wait,
};

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(long)]
        concurrency: NonZeroU16,

        #[command(flatten)]
        request: RequestArgs,
    },

    Submit {
        target: String,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Wait {
        target: String,

        #[arg(long, default_value_t = 300, value_parser = clap::value_parser!(u64).range(1..=86400))]
        timeout_seconds: u64,
    },

    Cancel {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            concurrency,
            request,
        } => create(client, name, concurrency, request, json).await?,
        Command::Submit {
            target,
            file,
            request,
        } => submit(client, target, file, request, json).await?,
        Command::Ls => list(client, json).await?,
        Command::Inspect(args) => {
            let response: Inspection = client.get(&path(&args.target)?).await?;
            output::describe(json, &response)?;
        }
        Command::Wait {
            target,
            timeout_seconds,
        } => return wait_for(client, &target, Duration::from_secs(timeout_seconds), json).await,
        Command::Cancel { target, request } => {
            let request_id = request.announce("job group cancellation", json);
            let path = route::job_group_cancel(route::selector(&target)?);
            finish(client, &path, request_id, json).await?;
        }
        Command::Rm { target, request } => {
            let request_id = request.announce("job group removal", json);
            let path = route::job_group_remove(route::selector(&target)?);
            finish(client, &path, request_id, json).await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn finish(client: &Client, path: &str, request_id: RequestId, json: bool) -> Result<()> {
    let response: Inspection = client.post(path, &IdempotentRequest { request_id }).await?;
    show(&response, json)?;
    Ok(())
}

async fn list(client: &Client, json: bool) -> Result<()> {
    let groups: Vec<Group> = client.get(route::JOB_GROUPS).await?;
    let projects = project::column(client).await?;
    let projects = projects.as_ref();
    output::show(json, &groups, |out| {
        writeln!(
            out,
            "{}ID\tNAME\tLIMIT\tSTATE",
            ProjectNames::header(projects)
        )?;
        for group in &groups {
            writeln!(
                out,
                "{}{}\t{}\t{}\t{}",
                ProjectNames::cell(projects, group.project),
                group.id,
                group.spec.name,
                group.spec.concurrency,
                group.state
            )?;
        }
        Ok(())
    })?;
    Ok(())
}

async fn submit(
    client: &Client,
    target: String,
    file: PathBuf,
    request: RequestArgs,
    json: bool,
) -> Result<()> {
    let request = SubmitRequest {
        spec: read_definition(&file)?,
        request_id: request.announce("job group submission", json),
    };
    let path = route::job_group_submit(route::selector(&target)?);
    let response: WorkloadInspection = client.post(&path, &request).await?;
    output::show(json, &response, |out| {
        writeln!(
            out,
            "{} {} accepted",
            response.workload.id, response.workload.name
        )
    })?;
    Ok(())
}

async fn create(
    client: &Client,
    name: String,
    concurrency: NonZeroU16,
    request: RequestArgs,
    json: bool,
) -> Result<()> {
    let spec = Spec {
        name: name.parse()?,
        concurrency,
    };
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("job group", json),
        spec,
    };
    let response: Inspection = client.post(route::JOB_GROUPS, &request).await?;
    show(&response, json)?;
    Ok(())
}

// A timeout leaves accepted work and the queue as they are; the exit code
// tells it apart from the group's own outcome.
async fn wait_for(
    client: &Client,
    target: &str,
    timeout: Duration,
    json: bool,
) -> Result<ExitCode> {
    let path = path(target)?;
    let mut last = None;
    let settled = wait::poll(timeout, async || {
        let response: Inspection = client.get(&path).await?;
        let code = match response.progress {
            Progress::Succeeded | Progress::Removed => Some(ExitCode::SUCCESS),
            Progress::Failed => Some(ExitCode::FAILURE),
            Progress::Cancelled => Some(ExitCode::from(exit::INTERRUPTED)),
            Progress::Unknown => Some(ExitCode::from(exit::NO_OUTCOME)),
            Progress::Pending => None,
        };
        last = Some(response);
        Ok(code)
    })
    .await?;
    if let Some(response) = &last {
        show(response, json)?;
    }
    settled.ok_or_else(|| {
        Error::timed_out("job-group wait timed out; accepted execution and queue remain unchanged")
    })
}

fn path(target: &str) -> Result<String> {
    Ok(route::job_group(route::selector(target)?))
}

fn show(inspection: &Inspection, json: bool) -> io::Result<()> {
    output::show(json, inspection, |out| {
        writeln!(
            out,
            "{} {} {}: {}/{} occupied, {} queued, {} members",
            inspection.group.id,
            inspection.group.spec.name,
            inspection.progress,
            inspection.occupied,
            inspection.group.spec.concurrency,
            inspection.queued,
            inspection.members.len()
        )
    })
}
