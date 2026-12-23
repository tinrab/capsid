use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
};

use capsid_client::Client;
use capsid_core::units::KIB;
use capsid_error::{Error, Result};
use capsid_model::{
    Selector,
    api::route,
    autoscale::{
        Action, Mutation,
        queue::{Mutation as QueueMutation, Report, State},
    },
    workload::Inspection,
};
use capsid_protocol::read_bounded;
use clap::{Args, Subcommand};
use serde::de::DeserializeOwned;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::Output,
};

const MAX_QUEUE_BYTES: u64 = 256 * KIB;

const STDIN: &str = "-";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Keep the number of replicas as it is")]
    Pause(Selection),

    #[command(about = "Let autoscaling change the number of replicas again")]
    Resume(Selection),

    #[command(subcommand, about = "The queue that a workload scales by")]
    Queue(QueueCommand),
}

#[derive(Subcommand)]
pub(crate) enum QueueCommand {
    #[command(about = "Show the queue's reporter and its last report")]
    Inspect(TargetArgs),

    #[command(about = "Send a report from a JSON file, or standard input with -")]
    Report(QueueFile),

    #[command(about = "Change who reports, from a JSON file or standard input with -")]
    Control(QueueFile),
}

#[derive(Args)]
pub(crate) struct QueueFile {
    target: Selector,

    file: PathBuf,
}

#[derive(Args)]
pub(crate) struct Selection {
    target: Selector,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Pause(selection) => change(client, selection, Action::Pause, output).await?,
        Command::Resume(selection) => change(client, selection, Action::Resume, output).await?,
        Command::Queue(command) => queue(client, command, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn change(
    client: &Client,
    selection: Selection,
    action: Action,
    output: Output,
) -> Result<()> {
    let path = route::workload_autoscale(&selection.target);
    let mutation = Mutation {
        request_id: selection.request.announce("autoscale", output),
        action,
    };
    let inspection: Inspection = client.post(&path, &mutation).await?;
    output.show(&inspection, |out| {
        writeln!(
            out,
            "{} autoscaling {}",
            inspection.workload.name,
            match action {
                Action::Pause => "paused",
                Action::Resume => "resumed",
            }
        )
    })?;
    Ok(())
}

async fn queue(client: &Client, command: QueueCommand, output: Output) -> Result<()> {
    let state: State = match command {
        QueueCommand::Inspect(args) => client.get(&route::workload_queue(&args.target)).await?,
        QueueCommand::Report(file) => {
            let path = route::workload_queue_report(&file.target);
            let report: Report = read_input(&file.file)?;
            client.post(&path, &report).await?
        }
        QueueCommand::Control(file) => {
            let path = route::workload_queue(&file.target);
            let mutation: QueueMutation = read_input(&file.file)?;
            output.announce("queue", mutation.request_id, "");
            client.post(&path, &mutation).await?
        }
    };
    output.describe(&state)?;
    Ok(())
}

fn read_input<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let input: Box<dyn Read> = if path == Path::new(STDIN) {
        Box::new(io::stdin())
    } else {
        Box::new(File::open(path)?)
    };
    let bytes = read_bounded(input, MAX_QUEUE_BYTES)?;
    serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid queue JSON").with_source(error))
}
