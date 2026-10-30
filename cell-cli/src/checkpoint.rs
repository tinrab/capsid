//! Explicit session suspension and restore through the selected Cell daemon.

use crate::output;
use cell::{
    checkpoint::{CreateRequest, MutationRequest, Record, State},
    client::Client,
    domain::{Operation, OperationState, RequestId},
    error::{BoundaryError, Category},
};
use clap::Subcommand;
use std::{
    io::{self, Write as _},
    time::{Duration, Instant},
};

#[derive(Subcommand)]
pub enum Commands {
    /// Save memory and private disk, then suspend the instance and release its VM.
    Create {
        instance: String,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
        /// Return the accepted operation before capture finishes.
        #[arg(short = 'd', long)]
        detach: bool,
    },
    /// List checkpoints retained by this daemon.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect source attempt, file sizes, compatibility, and operation state.
    Inspect {
        target: String,
        #[arg(long)]
        json: bool,
    },
    /// Delete an unused checkpoint while retaining its lifecycle receipt.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<()> {
    match command {
        Commands::Create {
            instance,
            name,
            request_id,
            json,
            detach,
        } => {
            let request = CreateRequest {
                request_id: request_id.unwrap_or_default(),
                instance,
                name,
            };
            eprintln!("Checkpoint request {}", request.request_id);
            let mut record: Record = client.post("/v1/checkpoints", &request).await?;
            let deadline = Instant::now() + Duration::from_secs(300);
            while !detach && matches!(record.state, State::Creating | State::Captured) {
                pending(deadline, request.request_id)?;
                tokio::time::sleep(Duration::from_millis(100)).await;
                record = client
                    .get(&format!("/v1/checkpoints/{}", record.id))
                    .await?;
            }
            show(&record, json)?;
            if let State::Failed { error, .. } = record.state {
                return Err(io::Error::other(error));
            }
            Ok(())
        }
        Commands::Ls { json } => {
            let records: Vec<Record> = client.get("/v1/checkpoints").await?;
            if json {
                return crate::print_json(&records);
            }
            for record in records {
                show(&record, false)?;
            }
            Ok(())
        }
        Commands::Inspect { target, json: _ } => {
            let record: Record = client.get(&path(&target)?).await?;
            crate::print_json(&record)
        }
        Commands::Rm {
            target,
            request_id,
            json,
        } => {
            let request = MutationRequest {
                request_id: request_id.unwrap_or_default(),
            };
            let mut record: Record = client
                .post(&format!("{}/remove", path(&target)?), &request)
                .await?;
            let deadline = Instant::now() + Duration::from_secs(30);
            while matches!(record.state, State::Deleting) {
                pending(deadline, request.request_id)?;
                tokio::time::sleep(Duration::from_millis(100)).await;
                record = client
                    .get(&format!("/v1/checkpoints/{}", record.id))
                    .await?;
            }
            show(&record, json)
        }
    }
}

#[derive(serde::Deserialize)]
struct Restored {
    checkpoint: Record,
    operation: Operation,
}

pub async fn restore(
    client: &Client,
    target: &str,
    request_id: Option<RequestId>,
    json: bool,
) -> io::Result<()> {
    let request = MutationRequest {
        request_id: request_id.unwrap_or_default(),
    };
    eprintln!("Restore request {}", request.request_id);
    let mut reply: Restored = client
        .post(&format!("{}/restore", path(target)?), &request)
        .await?;
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        match &reply.operation.state {
            OperationState::Failed { reason, code } => {
                return Err(
                    BoundaryError::new(code.unwrap_or(Category::Internal), reason.clone())
                        .into_io(),
                );
            }
            OperationState::Complete if !matches!(reply.checkpoint.state, State::Restoring { attempt, .. } if Some(attempt) == reply.operation.attempt) =>
            {
                break;
            }
            _ => {}
        }
        pending(deadline, request.request_id)?;
        tokio::time::sleep(Duration::from_millis(100)).await;
        reply.checkpoint = client
            .get(&format!("/v1/checkpoints/{}", reply.checkpoint.id))
            .await?;
        reply.operation = client
            .get(&format!("/v1/operations/{}", reply.operation.id))
            .await?;
    }
    if json {
        crate::print_json(
            &serde_json::json!({"checkpoint":reply.checkpoint,"operation":reply.operation}),
        )
    } else {
        writeln!(
            output::stdout(),
            "Restored instance {} attempt {}",
            reply.operation.instance,
            reply
                .operation
                .attempt
                .ok_or_else(|| io::Error::other("restore receipt has no attempt identity"))?
        )
    }
}
fn pending(deadline: Instant, request: RequestId) -> io::Result<()> {
    if Instant::now() >= deadline {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("checkpoint operation remains pending; retry with --request-id {request}"),
        ));
    }
    Ok(())
}
fn path(target: &str) -> io::Result<String> {
    if target.is_empty()
        || target.len() > 63
        || !target
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "checkpoint requires a name or UUID",
        ));
    }
    Ok(format!("/v1/checkpoints/{target}"))
}
fn show(record: &Record, json: bool) -> io::Result<()> {
    if json {
        return crate::print_json(record);
    }
    let state = match record.state {
        State::Creating => "creating",
        State::Captured => "cleanup",
        State::Ready => "ready",
        State::Restoring { .. } => "restoring",
        State::Failed { .. } => "failed",
        State::Deleting => "deleting",
        State::Deleted => "deleted",
    };
    writeln!(
        output::stdout(),
        "{} {} {} instance={} bytes={}{}",
        record.id,
        record.name.as_deref().unwrap_or("-"),
        state,
        record.instance,
        record
            .manifest
            .as_ref()
            .map_or(0, |manifest| manifest.stored_bytes()),
        record
            .last_error
            .as_ref()
            .map_or(String::new(), |error| format!(" error={error}"))
    )
}
