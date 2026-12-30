use std::{num::NonZeroU16, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, RequestId, Selector, Validate,
    api::route,
    job::group::{CreateRequest, Group, Inspection, Progress, Spec, SubmitRequest},
    workload::{Inspection as WorkloadInspection, Spec as WorkloadSpec},
};
use clap::Subcommand;

use crate::{
    build::build_manifest,
    cli::{RequestArgs, TargetArgs, parse},
    definition::read_manifest,
    exit,
    output::{Output, Table},
    wait,
};

const MAX_WAIT_SECONDS: u64 = 86_400;

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a group that runs a limited number of its jobs at once")]
    Create {
        name: Name,

        #[arg(long, help = "How many jobs run at once")]
        concurrency: NonZeroU16,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Add the job of a manifest to a group")]
    Submit {
        target: Selector,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the groups")]
    Ls,

    #[command(about = "Show a group with its jobs")]
    Inspect(TargetArgs),

    #[command(about = "Wait until every job of a group ended")]
    Wait {
        target: Selector,

        #[arg(
            long,
            default_value = "300s",
            value_parser = parse::duration,
            help = "How long to wait for the group to finish, from 1s to 1d"
        )]
        timeout: Duration,
    },

    #[command(about = "Cancel the jobs of a group that have not ended")]
    Cancel {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Remove a group")]
    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            concurrency,
            request,
        } => create(client, name, concurrency, request, output).await?,
        Command::Submit {
            target,
            file,
            request,
        } => submit(client, target, file, request, output).await?,
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let response: Inspection = client.get(&route::job_group(&args.target)).await?;
            output.describe(&response)?;
        }
        Command::Wait { target, timeout } => {
            parse::seconds(timeout, "--timeout", 1..=MAX_WAIT_SECONDS)?;
            return wait_for(client, &target, timeout, output).await;
        }
        Command::Cancel { target, request } => {
            let request_id = request.announce("job group cancellation", output);
            let path = route::job_group_cancel(&target);
            finish(client, &path, request_id, output).await?;
        }
        Command::Rm { target, request } => {
            let request_id = request.announce("job group removal", output);
            let path = route::job_group_remove(&target);
            finish(client, &path, request_id, output).await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn finish(client: &Client, path: &str, request_id: RequestId, output: Output) -> Result<()> {
    let response: Inspection = client.post(path, &IdempotentRequest { request_id }).await?;
    output.line(&response, &response.group.spec.name)?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let mut groups: Vec<Group> = client.list(route::JOB_GROUPS).await?;
    groups.sort_by(|one, other| one.spec.name.cmp(&other.spec.name));
    let mut table = Table::listing(client, "NAME\tLIMIT\tSTATE\tID").await?;
    for group in &groups {
        table.project_row(
            group.project,
            format_args!(
                "{}\t{}\t{}\t{}",
                group.spec.name, group.spec.concurrency, group.state, group.id
            ),
        );
    }

    output.table(&groups, table)?;
    Ok(())
}

async fn submit(
    client: &Client,
    target: Selector,
    file: PathBuf,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let (mut spec, build): (WorkloadSpec, _) = read_manifest(&file)?;
    if let Some(build) = build {
        let launch = &mut spec.template.launch;
        launch.image = build_manifest(client, &launch.image, build, output).await?;
    }

    let request = SubmitRequest {
        spec,
        request_id: request.announce("job group submission", output),
    };
    let path = route::job_group_submit(&target);
    let response: WorkloadInspection = client.post(&path, &request).await?;
    output.line(&response, &response.workload.name)?;
    Ok(())
}

async fn create(
    client: &Client,
    name: Name,
    concurrency: NonZeroU16,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let spec = Spec { name, concurrency };
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("job group creation", output),
        spec,
    };
    let response: Inspection = client.post(route::JOB_GROUPS, &request).await?;
    output.line(&response, &response.group.spec.name)?;
    Ok(())
}

// A timeout leaves accepted work and the queue as they are; the exit code
// tells it apart from the group's own outcome.
async fn wait_for(
    client: &Client,
    target: &Selector,
    timeout: Duration,
    output: Output,
) -> Result<ExitCode> {
    let path = route::job_group(target);
    let mut last = None;
    let settled = wait::poll_changes(client, timeout, async || {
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
        output.line(
            response,
            format_args!(
                "{} {}: {}/{} occupied, {} queued, {} members",
                response.group.spec.name,
                response.progress,
                response.occupied,
                response.group.spec.concurrency,
                response.queued,
                response.members.len()
            ),
        )?;
    }
    settled.ok_or_else(|| {
        Error::timed_out("job-group wait timed out; accepted execution and queue remain unchanged")
    })
}
