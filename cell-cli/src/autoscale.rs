//! Explicit policy ownership on the selected standalone controller.

use cell::{
    autoscale::{Action, Mutation, VERSION},
    client::Client,
    domain::RequestId,
    workload::Inspection,
};
use clap::{Args, Subcommand};
use std::{io, io::Write as _};

#[derive(Subcommand)]
pub enum Commands {
    /// Give the operator replica-count ownership until explicit resume.
    Pause(Selection),
    /// Resume the current policy after gathering fresh publication samples.
    Resume(Selection),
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
    let (selection, action) = match command {
        Commands::Pause(selection) => (selection, Action::Pause),
        Commands::Resume(selection) => (selection, Action::Resume),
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
