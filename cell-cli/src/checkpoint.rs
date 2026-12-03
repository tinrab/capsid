use std::{
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

use cell::error::{Error, Result};
use cell_client::Client;
use cell_model::{
    Category, IdempotentRequest, Name, OperationState, RequestId,
    api::{Creation, route},
    checkpoint::{Checkpoint, CreateRequest, ForkRequest, RestoreReply, State},
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs},
    instance, output, wait,
};

const CREATE_TIMEOUT: Duration = Duration::from_secs(300);

const REMOVE_TIMEOUT: Duration = Duration::from_secs(30);

const RESTORE_TIMEOUT: Duration = Duration::from_secs(300);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(subcommand)]
    Checkpoint(CheckpointCommand),

    Restore(RestoreArgs),
}

#[derive(Subcommand)]
pub(crate) enum CheckpointCommand {
    Create {
        instance: String,

        #[arg(long)]
        name: Option<String>,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(short = 'd', long)]
        detach: bool,
    },

    Ls,

    Inspect(TargetArgs),

    Fork {
        target: String,

        #[arg(long)]
        name: Name,

        #[command(flatten)]
        request: RequestArgs,
    },

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    target: String,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Checkpoint(command) => checkpoint(client, command, json).await?,
        Command::Restore(args) => restore(client, args, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn checkpoint(client: &Client, command: CheckpointCommand, json: bool) -> Result<()> {
    match command {
        CheckpointCommand::Create {
            instance,
            name,
            request,
            detach,
        } => {
            let request = CreateRequest {
                request_id: request.announce("checkpoint", json),
                instance,
                name,
            };
            let record: Checkpoint = client.post(route::CHECKPOINTS, &request).await?;
            let record = if detach {
                record
            } else {
                settle(
                    client,
                    record,
                    request.request_id,
                    CREATE_TIMEOUT,
                    |state| !matches!(state, State::Creating | State::Captured),
                )
                .await?
            };
            show(&record, json)?;
            if let State::Failed { error, .. } = record.state {
                return Err(Error::internal(error));
            }
        }
        CheckpointCommand::Ls => {
            let records: Vec<Checkpoint> = client.get(route::CHECKPOINTS).await?;
            output::show(json, &records, |out| {
                for record in &records {
                    describe(out, record)?;
                }
                Ok(())
            })?;
        }
        CheckpointCommand::Inspect(args) => {
            let record: Checkpoint = client.get(&path(&args.target)?).await?;
            show(&record, json)?;
        }
        CheckpointCommand::Fork {
            target,
            name,
            request,
        } => {
            let request = ForkRequest {
                request_id: request.announce("fork", json),
                name,
            };
            let creation: Creation = client
                .post(&route::checkpoint_fork(route::selector(&target)?), &request)
                .await?;
            instance::wait_operation(client, creation.operation.clone()).await?;
            output::show(json, &creation, |out| {
                writeln!(out, "{}", creation.instance.spec.name)
            })?;
        }
        CheckpointCommand::Rm { target, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("checkpoint removal", json),
            };
            let record: Checkpoint = client
                .post(
                    &route::checkpoint_remove(route::selector(&target)?),
                    &request,
                )
                .await?;
            let record = settle(
                client,
                record,
                request.request_id,
                REMOVE_TIMEOUT,
                |state| !matches!(state, State::Deleting),
            )
            .await?;
            show(&record, json)?;
        }
    }
    Ok(())
}

async fn settle(
    client: &Client,
    record: Checkpoint,
    request: RequestId,
    timeout: Duration,
    settled: impl Fn(&State) -> bool,
) -> Result<Checkpoint> {
    let path = route::checkpoint(record.id);
    let mut observed = wait::Observed::new(client, path, record);
    wait::until(
        timeout,
        async || {
            let record: Checkpoint = observed.next().await?;
            Ok(settled(&record.state).then_some(record))
        },
        || pending(request),
    )
    .await
}

async fn restore(client: &Client, args: RestoreArgs, json: bool) -> Result<()> {
    let request = IdempotentRequest {
        request_id: args.request.announce("restore", json),
    };
    let first: RestoreReply = client
        .post(
            &route::checkpoint_restore(route::selector(&args.target)?),
            &request,
        )
        .await?;
    let checkpoint = route::checkpoint(first.checkpoint.id);
    let operation = route::operation(first.operation.id);
    let mut current = Some(first);
    let restored = wait::until(
        RESTORE_TIMEOUT,
        async || {
            let reply = match current.take() {
                Some(reply) => reply,
                None => RestoreReply {
                    checkpoint: client.get(&checkpoint).await?,
                    operation: client.get(&operation).await?,
                },
            };
            match &reply.operation.state {
                OperationState::Failed { reason, code } => Err(Error::new(
                    code.unwrap_or(Category::Internal),
                    reason.clone(),
                )),
                OperationState::Complete if !restoring(&reply) => Ok(Some(reply)),
                _ => Ok(None),
            }
        },
        || pending(request.request_id),
    )
    .await?;
    let attempt = restored
        .operation
        .attempt
        .ok_or_else(|| Error::internal("restore receipt has no attempt identity"))?;
    output::show(json, &restored, |out| {
        writeln!(
            out,
            "Restored instance {} attempt {attempt}",
            restored.operation.instance
        )
    })?;
    Ok(())
}

fn restoring(reply: &RestoreReply) -> bool {
    matches!(
        reply.checkpoint.state,
        State::Restoring { attempt, .. } if Some(attempt) == reply.operation.attempt
    )
}

fn pending(request: RequestId) -> String {
    format!("checkpoint operation remains pending; retry with --request-id {request}")
}

fn path(target: &str) -> Result<String> {
    Ok(route::checkpoint(route::selector(target)?))
}

fn show(record: &Checkpoint, json: bool) -> Result<()> {
    output::show(json, record, |out| describe(out, record))?;
    Ok(())
}

fn describe(out: &mut impl Write, record: &Checkpoint) -> io::Result<()> {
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
        out,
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
