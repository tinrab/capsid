use std::{
    fs::File,
    io::{self, Read, Write},
    path::{Path, PathBuf},
};

use cell::{
    autoscale::{
        Action, Mutation,
        queue::{Mutation as QueueMutation, Report, State},
    },
    client::{Client, route},
    error::{Error, Result},
    workload::Inspection,
};
use cell_protocol::read_bounded;
use clap::{Args, Subcommand};
use serde::de::DeserializeOwned;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output,
};

const MAX_QUEUE_BYTES: u64 = 256 * 1024;

const STDIN: &str = "-";

#[derive(Subcommand)]
pub(crate) enum Command {
    Pause(Selection),

    Resume(Selection),

    Queue {
        #[command(subcommand)]
        command: QueueCommand,
    },
}

#[derive(Subcommand)]
pub(crate) enum QueueCommand {
    Inspect(TargetArgs),

    Report(QueueFile),

    Control(QueueFile),
}

#[derive(Args)]
pub(crate) struct QueueFile {
    target: String,

    file: PathBuf,
}

#[derive(Args)]
pub(crate) struct Selection {
    target: String,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<()> {
    match command {
        Command::Pause(selection) => change(client, selection, Action::Pause, json).await,
        Command::Resume(selection) => change(client, selection, Action::Resume, json).await,
        Command::Queue { command } => queue(client, command, json).await,
    }
}

async fn change(client: &Client, selection: Selection, action: Action, json: bool) -> Result<()> {
    let path = format!(
        "{}/autoscale",
        route::select(route::WORKLOADS, &selection.target)?
    );
    let mutation = Mutation {
        request_id: selection.request.announce("autoscale", json),
        action,
    };
    let inspection: Inspection = client.post(&path, &mutation).await?;
    output::show(json, &inspection, |out| {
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

async fn queue(client: &Client, command: QueueCommand, json: bool) -> Result<()> {
    let state: State = match command {
        QueueCommand::Inspect(args) => client.get(&queue_path(&args.target)?).await?,
        QueueCommand::Report(file) => {
            let path = format!("{}/report", queue_path(&file.target)?);
            let report: Report = read_input(&file.file)?;
            client.post(&path, &report).await?
        }
        QueueCommand::Control(file) => {
            let path = queue_path(&file.target)?;
            let mutation: QueueMutation = read_input(&file.file)?;
            output::announce("queue", mutation.request_id, json);
            client.post(&path, &mutation).await?
        }
    };
    output::print_json(&state)?;
    Ok(())
}

fn queue_path(target: &str) -> Result<String> {
    Ok(format!(
        "{}/autoscale/queue",
        route::select(route::WORKLOADS, target)?
    ))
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
