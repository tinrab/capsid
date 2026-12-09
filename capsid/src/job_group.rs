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
    IdempotentRequest, RequestId, Selector, Validate,
    api::route,
    job::group::{CreateRequest, Group, Inspection, Progress, Spec, SubmitRequest},
    workload::Inspection as WorkloadInspection,
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    definition::read_definition,
    exit,
    output::{Output, Table},
    wait,
};

const MAX_WAIT_SECONDS: u64 = 86_400;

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
        target: Selector,

        file: PathBuf,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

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

    Cancel {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },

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
    show(&response, output)?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let mut groups: Vec<Group> = client.list(route::JOB_GROUPS).await?;
    groups.sort_by(|one, other| one.spec.name.cmp(&other.spec.name));
    let mut table = Table::listing(client, "ID\tNAME\tLIMIT\tSTATE").await?;
    for group in &groups {
        table.project_row(
            group.project,
            format_args!(
                "{}\t{}\t{}\t{}",
                group.id, group.spec.name, group.spec.concurrency, group.state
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
    let request = SubmitRequest {
        spec: read_definition(&file)?,
        request_id: request.announce("job group submission", output),
    };
    let path = route::job_group_submit(&target);
    let response: WorkloadInspection = client.post(&path, &request).await?;
    output.show(&response, |out| {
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
    output: Output,
) -> Result<()> {
    let spec = Spec {
        name: name.parse()?,
        concurrency,
    };
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("job group", output),
        spec,
    };
    let response: Inspection = client.post(route::JOB_GROUPS, &request).await?;
    show(&response, output)?;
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
        show(response, output)?;
    }
    settled.ok_or_else(|| {
        Error::timed_out("job-group wait timed out; accepted execution and queue remain unchanged")
    })
}

fn show(inspection: &Inspection, output: Output) -> io::Result<()> {
    output.show(inspection, |out| {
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
