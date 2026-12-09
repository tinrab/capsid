use std::{
    io::{self, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, NodeId, OperationState, RequestId, Selector,
    api::{Creation, route},
    checkpoint::{Checkpoint, CreateRequest, Export, ForkRequest, RestoreReply, State},
    cluster::Labels,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs, parse},
    instance,
    output::{Output, Table},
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
    Create(CreateArgs),

    Ls,

    Inspect(TargetArgs),

    Fork(ForkArgs),

    Export(TargetArgs),

    Rm {
        target: Selector,

        #[command(flatten)]
        request: RequestArgs,
    },
}

#[derive(Args)]
pub(crate) struct CreateArgs {
    instance: String,

    #[arg(long)]
    name: Option<String>,

    #[command(flatten)]
    request: RequestArgs,

    #[arg(short = 'd', long)]
    detach: bool,
}

#[derive(Args)]
pub(crate) struct ForkArgs {
    target: Selector,

    #[arg(long)]
    name: Name,

    #[arg(long = "node", conflicts_with_all = ["labels", "anywhere"])]
    node: Option<NodeId>,

    #[arg(long = "label", value_parser = parse::label)]
    labels: Vec<(String, String)>,

    #[arg(long, help = "Any online worker that can restore the checkpoint")]
    anywhere: bool,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    target: Selector,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Checkpoint(CheckpointCommand::Create(args)) => create(client, args, output).await,
        Command::Checkpoint(CheckpointCommand::Ls) => list(client, output).await,
        Command::Checkpoint(CheckpointCommand::Inspect(args)) => {
            let record: Checkpoint = client.get(&route::checkpoint(&args.target)).await?;
            show(&record, output)
        }
        Command::Checkpoint(CheckpointCommand::Fork(args)) => fork(client, args, output).await,
        Command::Checkpoint(CheckpointCommand::Export(args)) => {
            export(client, &args.target, output).await
        }
        Command::Checkpoint(CheckpointCommand::Rm { target, request }) => {
            remove(client, &target, request, output).await
        }
        Command::Restore(args) => restore(client, args, output).await,
    }
}

async fn create(client: &Client, args: CreateArgs, output: Output) -> Result<ExitCode> {
    let request = CreateRequest {
        request_id: args.request.announce("checkpoint", output),
        instance: args.instance,
        name: args.name,
    };
    let record: Checkpoint = client.post(route::CHECKPOINTS, &request).await?;
    let record = if args.detach {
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
    let code = show(&record, output)?;
    if let State::Failed { error, .. } = record.state {
        return Err(Error::internal(error));
    }
    Ok(code)
}

async fn list(client: &Client, output: Output) -> Result<ExitCode> {
    let records: Vec<Checkpoint> = client.get(route::CHECKPOINTS).await?;
    let mut table = Table::listing(client, "ID\tNAME\tSTATE\tINSTANCE\tBYTES").await?;
    for record in &records {
        table.project_row(
            record.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                record.id,
                record.name.as_deref().unwrap_or("-"),
                state_name(&record.state),
                record.instance,
                stored_bytes(record)
            ),
        );
    }

    output.table(&records, table)?;
    Ok(ExitCode::SUCCESS)
}

async fn fork(client: &Client, args: ForkArgs, output: Output) -> Result<ExitCode> {
    let labels = (args.anywhere || !args.labels.is_empty())
        .then(|| Labels::from_pairs(args.labels))
        .transpose()?;
    let request = ForkRequest {
        request_id: args.request.announce("fork", output),
        name: args.name,
        node: args.node,
        labels,
    };
    let creation: Creation = client
        .post(&route::checkpoint_fork(&args.target), &request)
        .await?;
    // A fork on another worker waits while the checkpoint travels there
    // through the controllers.
    instance::wait_operation_for(client, creation.operation.clone(), RESTORE_TIMEOUT, output)
        .await?;
    output.show(&creation, |out| {
        writeln!(out, "{}", creation.instance.spec.name)
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn export(client: &Client, target: &Selector, output: Output) -> Result<ExitCode> {
    let record: Checkpoint = client.post_empty(&route::checkpoint_export(target)).await?;
    let record = wait::until(
        EXPORT_TIMEOUT,
        async || {
            let record: Checkpoint = client.get(&route::checkpoint(record.id)).await?;
            Ok((record.export == Some(Export::Ready)).then_some(record))
        },
        || "the checkpoint is still being exported; run the export again to wait".into(),
    )
    .await?;
    show(&record, output)
}

async fn remove(
    client: &Client,
    target: &Selector,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request = IdempotentRequest {
        request_id: request.announce("checkpoint removal", output),
    };
    let record: Checkpoint = client
        .post(&route::checkpoint_remove(target), &request)
        .await?;
    let record = settle(
        client,
        record,
        request.request_id,
        REMOVE_TIMEOUT,
        |state| !matches!(state, State::Deleting),
    )
    .await?;
    show(&record, output)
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

async fn restore(client: &Client, args: RestoreArgs, output: Output) -> Result<ExitCode> {
    let request = IdempotentRequest {
        request_id: args.request.announce("restore", output),
    };
    let first: RestoreReply = client
        .post(&route::checkpoint_restore(&args.target), &request)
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
                OperationState::Failed { reason, category } => Err(Error::failure(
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
    output.show(&restored, |out| {
        writeln!(
            out,
            "Restored instance {} attempt {attempt}",
            restored.operation.instance
        )
    })?;
    Ok(ExitCode::SUCCESS)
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

fn show(record: &Checkpoint, output: Output) -> Result<ExitCode> {
    output.show(record, |out| describe(out, record))?;
    Ok(ExitCode::SUCCESS)
}

// A captured checkpoint still waits for its source to be cleaned up.
fn state_name(state: &State) -> &'static str {
    match state {
        State::Captured => "cleanup",
        state => state.kind().as_str(),
    }
}

fn stored_bytes(record: &Checkpoint) -> u64 {
    record
        .manifest
        .as_ref()
        .map_or(0, capsid_model::checkpoint::Manifest::stored_bytes)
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
