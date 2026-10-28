//! Reusable filesystem templates on the selected local daemon.

use std::{
    io,
    io::Write as _,
    time::{Duration, Instant},
};

use cell::{
    client::Client,
    domain::RequestId,
    template::{CreateRequest, Inspection, RemoveRequest, State, VERSION},
};
use clap::Subcommand;

#[derive(Subcommand)]
pub enum Commands {
    /// Seal the filesystem of an explicitly stopped standalone sandbox.
    Create {
        name: Option<String>,
        #[arg(long = "from")]
        instance: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
        #[arg(short = 'd', long)]
        detach: bool,
    },
    /// List templates, sizes, and current ownership waits.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect pinned dependencies, source identity, and accepted consumers.
    Inspect { target: String },
    /// Block new clones and collect the template after accepted consumers release it.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
}

pub async fn require(client: &Client) -> io::Result<()> {
    let health: serde_json::Value = client.get("/v1/health").await?;
    if health
        .get("template_version")
        .and_then(serde_json::Value::as_u64)
        != Some(u64::from(VERSION))
    {
        return Err(io::Error::other(
            "selected daemon does not support filesystem templates",
        ));
    }
    Ok(())
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<()> {
    require(client).await?;
    match command {
        Commands::Create {
            name,
            instance,
            request_id,
            json,
            detach,
        } => {
            let request = CreateRequest {
                request_id: request_id.unwrap_or_default(),
                instance,
                name,
            };
            eprintln!("Template request: {}", request.request_id);
            let deadline = Instant::now() + Duration::from_secs(180);
            let mut wait_reported = false;
            let mut inspection: Inspection = loop {
                match client.post("/v1/templates", &request).await {
                    Ok(inspection) => break inspection,
                    Err(error)
                        if !detach
                            && error.kind() == io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        if !wait_reported {
                            eprintln!("Waiting to capture template: {error}");
                            wait_reported = true;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(error) => return Err(error),
                }
            };
            while !detach && inspection.record.state == State::Creating {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!(
                            "template capture remains pending; inspect {} or retry request {}",
                            inspection.record.id, request.request_id
                        ),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                inspection = client
                    .get(&path(&inspection.record.id.to_string())?)
                    .await?;
            }
            show(&inspection, json)?;
            if let State::Failed { reason } = inspection.record.state {
                return Err(io::Error::other(reason));
            }
            Ok(())
        }
        Commands::Ls { json } => {
            let values: Vec<Inspection> = client.get("/v1/templates").await?;
            if json {
                return crate::print_json(&values);
            }
            for value in values {
                show(&value, false)?;
            }
            Ok(())
        }
        Commands::Inspect { target } => {
            let value: Inspection = client.get(&path(&target)?).await?;
            crate::print_json(&value)
        }
        Commands::Rm {
            target,
            request_id,
            json,
        } => {
            let request = RemoveRequest {
                request_id: request_id.unwrap_or_default(),
            };
            eprintln!("Template deletion request: {}", request.request_id);
            let inspection: Inspection = client
                .post(&format!("{}/remove", path(&target)?), &request)
                .await?;
            show(&inspection, json)
        }
    }
}

fn path(target: &str) -> io::Result<String> {
    cell::domain::validate_instance_selector(target)?;
    Ok(format!("/v1/templates/{target}"))
}

fn show(value: &Inspection, json: bool) -> io::Result<()> {
    if json {
        return crate::print_json(value);
    }
    writeln!(
        crate::output::stdout(),
        "{}\t{}\t{}\t{} bytes\t{} consumers{}",
        value.record.id,
        value.record.name.as_deref().unwrap_or("-"),
        match value.record.state {
            State::Creating => "creating",
            State::Ready => "ready",
            State::Failed { .. } => "failed",
            State::Deleting => "deleting",
            State::Deleted => "deleted",
        },
        value.record.reserved_bytes,
        value.consumers.len() + value.workload_consumers.len() + value.pool_consumers.len(),
        value
            .record
            .blocked
            .as_ref()
            .map_or(String::new(), |reason| format!("\t{reason}"))
    )
}
