//! Explicit policy ownership on the selected standalone controller.

use std::{
    io::{self, Read as _, Write as _},
    path::PathBuf,
};

use cell::{
    autoscale::{Action, Mutation, VERSION},
    client::Client,
    domain::RequestId,
    workload::Inspection,
};
use clap::{Args, Subcommand};

#[derive(Subcommand)]
pub enum Commands {
    /// Give the operator replica-count ownership until explicit resume.
    Pause(Selection),
    /// Resume the current policy after gathering fresh demand observations.
    Resume(Selection),
    /// Report application queue demand and cooperate with idle retirement.
    Queue {
        #[command(subcommand)]
        command: QueueCommands,
    },
}
#[derive(Subcommand)]
pub enum QueueCommands {
    /// Inspect the current reporter and retirement operation as JSON.
    Inspect { target: String },
    /// Submit a complete report from a JSON file, or standard input with '-'.
    Report(QueueFile),
    /// Submit a registration or acknowledgement mutation with a stable request_id.
    Control(QueueFile),
}
#[derive(Args)]
pub struct QueueFile {
    target: String,
    file: PathBuf,
}

#[derive(Args)]
pub struct Selection {
    target: String,
    #[arg(long)]
    request_id: Option<RequestId>,
    #[arg(long)]
    json: bool,
}

pub async fn require(client: &Client) -> io::Result<()> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("autoscale_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support local service autoscaling",
        ));
    }
    Ok(())
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<()> {
    require(client).await?;
    if let Commands::Queue { command } = command {
        return queue(client, command).await;
    }
    let (selection, action) = match command {
        Commands::Pause(selection) => (selection, Action::Pause),
        Commands::Resume(selection) => (selection, Action::Resume),
        Commands::Queue { .. } => {
            return Err(io::Error::other("queue command was already dispatched"));
        }
    };
    let target = &selection.target;
    if target.is_empty()
        || target.len() > 63
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    {
        return Err(io::Error::other(
            "autoscale requires a workload name or UUID",
        ));
    }
    let mutation = Mutation {
        request_id: selection.request_id.unwrap_or_default(),
        action,
    };
    eprintln!("Autoscale request: {}", mutation.request_id);
    let inspection: Inspection = client
        .post(&format!("/v1/workloads/{target}/autoscale"), &mutation)
        .await?;
    if selection.json {
        crate::print_json(&inspection)
    } else {
        writeln!(
            crate::output::stdout(),
            "{} autoscaling {}",
            inspection.workload.name,
            match action {
                Action::Pause => "paused",
                Action::Resume => "resumed",
            }
        )
    }
}

async fn queue(client: &Client, command: QueueCommands) -> io::Result<()> {
    let (target, file, report) = match command {
        QueueCommands::Inspect { target } => {
            validate_target(&target)?;
            let state: cell::autoscale::queue::State = client
                .get(&format!("/v1/workloads/{target}/autoscale/queue"))
                .await?;
            return crate::print_json(&state);
        }
        QueueCommands::Report(file) => (file.target, file.file, true),
        QueueCommands::Control(file) => (file.target, file.file, false),
    };
    validate_target(&target)?;
    let mut bytes = Vec::new();
    let input: Box<dyn io::Read> = if file == std::path::Path::new("-") {
        Box::new(io::stdin())
    } else {
        Box::new(std::fs::File::open(file)?)
    };
    input.take(262_145).read_to_end(&mut bytes)?;
    if bytes.len() > 262_144 {
        return Err(io::Error::other("queue JSON exceeds 256 KiB"));
    }
    let path = format!("/v1/workloads/{target}/autoscale/queue");
    let state: cell::autoscale::queue::State = if report {
        let value: cell::autoscale::queue::Report = serde_json::from_slice(&bytes)?;
        client.post(&format!("{path}/report"), &value).await?
    } else {
        let value: cell::autoscale::queue::Mutation = serde_json::from_slice(&bytes)?;
        eprintln!("Queue request: {}", value.request_id);
        client.post(&path, &value).await?
    };
    crate::print_json(&state)
}

fn validate_target(target: &str) -> io::Result<()> {
    if target.is_empty()
        || target.len() > 63
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    {
        return Err(io::Error::other(
            "queue operation requires a workload name or UUID",
        ));
    }
    Ok(())
}
