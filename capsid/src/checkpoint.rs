use std::{
    collections::BTreeMap,
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_error::{Error, Result};
use capsid_model::{
    Category, IdempotentRequest, Name, NodeId, OperationState, RequestId,
    api::{Creation, route},
    checkpoint::{Checkpoint, CreateRequest, Export, ForkRequest, RestoreReply, State},
    cluster::Labels,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs},
    daemon, instance, output,
    project::{self, ProjectNames},
    wait,
};

const CREATE_TIMEOUT: Duration = Duration::from_secs(300);

const REMOVE_TIMEOUT: Duration = Duration::from_secs(30);

const RESTORE_TIMEOUT: Duration = Duration::from_secs(300);

const EXPORT_TIMEOUT: Duration = Duration::from_secs(600);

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

        #[arg(long = "node", conflicts_with_all = ["labels", "anywhere"])]
        node: Option<NodeId>,

        #[arg(long = "label", value_parser = daemon::label)]
        labels: Vec<(String, String)>,

        // Any online worker that can restore the checkpoint.
        #[arg(long)]
        anywhere: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    Export(TargetArgs),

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
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &records, |out| {
                writeln!(
                    out,
                    "{}ID\tNAME\tSTATE\tINSTANCE\tBYTES",
                    ProjectNames::header(projects)
                )?;
                for record in &records {
                    writeln!(
                        out,
                        "{}{}\t{}\t{}\t{}\t{}",
                        ProjectNames::cell(projects, record.project),
                        record.id,
                        record.name.as_deref().unwrap_or("-"),
                        state_name(&record.state),
                        record.instance,
                        stored_bytes(record)
                    )?;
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
            node,
            labels,
            anywhere,
            request,
        } => {
            let labels = (anywhere || !labels.is_empty())
                .then(|| Labels::try_from(labels.into_iter().collect::<BTreeMap<_, _>>()))
                .transpose()?;
            let request = ForkRequest {
                request_id: request.announce("fork", json),
                name,
                node,
                labels,
            };
            let creation: Creation = client
                .post(&route::checkpoint_fork(route::selector(&target)?), &request)
                .await?;
            // A fork on another worker waits while the checkpoint travels
            // there through the controllers.
            instance::wait_operation_for(client, creation.operation.clone(), RESTORE_TIMEOUT, json)
                .await?;
            output::show(json, &creation, |out| {
                writeln!(out, "{}", creation.instance.spec.name)
            })?;
        }
        CheckpointCommand::Export(args) => {
            let path = route::checkpoint_export(route::selector(&args.target)?);
            let record: Checkpoint = client.post(&path, &()).await?;
            let record = wait::until(
                EXPORT_TIMEOUT,
                async || {
                    let record: Checkpoint = client.get(&route::checkpoint(record.id)).await?;
                    Ok((record.export == Some(Export::Ready)).then_some(record))
                },
                || "the checkpoint is still being exported; run the export again to wait".into(),
            )
            .await?;
            show(&record, json)?;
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
                OperationState::Failed { reason, category } => Err(Error::new(
                    category.unwrap_or(Category::Internal),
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

fn state_name(state: &State) -> &'static str {
    match state {
        State::Creating => "creating",
        State::Captured => "cleanup",
        State::Ready => "ready",
        State::Restoring { .. } => "restoring",
        State::Failed { .. } => "failed",
        State::Deleting => "deleting",
        State::Deleted => "deleted",
    }
}

fn stored_bytes(record: &Checkpoint) -> u64 {
    record
        .manifest
        .as_ref()
        .map_or(0, |manifest| manifest.stored_bytes())
}

fn describe(out: &mut impl Write, record: &Checkpoint) -> io::Result<()> {
    let export = match record.export {
        None => "",
        Some(Export::Requested) => " export=requested",
        Some(Export::Ready) => " export=controllers",
    };
    writeln!(
        out,
        "{} {} {} instance={} bytes={}{export}{}",
        record.id,
        record.name.as_deref().unwrap_or("-"),
        state_name(&record.state),
        record.instance,
        stored_bytes(record),
        record
            .last_error
            .as_ref()
            .map_or(String::new(), |error| format!(" error={error}"))
    )
}
