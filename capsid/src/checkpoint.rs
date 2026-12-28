use std::{fmt::Display, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, OperationState, RequestId, Selector,
    api::route,
    checkpoint::{
        Checkpoint, CreateRequest, Export, Manifest, PageCache, RestoreReply, ShareRequest, State,
    },
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TargetArgs, TimeoutArgs, WaitArgs},
    dataset::Audience,
    fork,
    output::{Output, Table, or_dash},
    wait::{self, Progress},
};

pub(crate) const CREATE_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) const REMOVE_TIMEOUT: Duration = Duration::from_secs(30);

const RESTORE_TIMEOUT: Duration = Duration::from_secs(300);

const EXPORT_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Checkpoints of Firecracker sandboxes: their memory and disks, to resume from later or to copy"
    )]
    Checkpoint(CheckpointCommand),

    #[command(about = "Take a sandbox back to its checkpoint, which stops it first if it runs")]
    Restore(RestoreArgs),

    #[command(
        about = "Start copies of a running sandbox, with its processes, memory, and files as they are now"
    )]
    Fork(fork::SandboxArgs),
}

#[derive(Subcommand)]
pub(crate) enum CheckpointCommand {
    #[command(about = "Capture a running sandbox, which then stops unless --keep-running")]
    Create(CreateArgs),

    #[command(about = "List the checkpoints")]
    Ls,

    #[command(about = "Show a checkpoint")]
    Inspect(TargetArgs),

    #[command(about = "Start new sandboxes from a checkpoint")]
    Fork(fork::CheckpointArgs),

    #[command(about = "Copy a checkpoint to the controllers, where it outlives its worker")]
    Export {
        target: Selector,

        #[command(flatten)]
        wait: WaitArgs,
    },

    #[command(
        about = "Let the projects below fork a checkpoint and name it as a seed, or no longer"
    )]
    Share {
        target: Selector,

        #[arg(
            long,
            value_enum,
            help = "Who may use the checkpoint beside its own project"
        )]
        with: Audience,
    },

    #[command(about = "Remove a checkpoint")]
    Rm {
        target: Selector,

        #[command(flatten)]
        wait: WaitArgs,

        #[command(flatten)]
        request: RequestArgs,
    },
}

#[derive(Args)]
pub(crate) struct CreateArgs {
    instance: Selector,

    #[arg(long, help = "A name to call the checkpoint by")]
    name: Option<String>,

    #[arg(
        long,
        help = "The sandbox pauses for the capture and keeps running, instead of stopping"
    )]
    keep_running: bool,

    #[arg(
        long,
        help = "What to do with the files that the guest has cached: `drop` makes the checkpoint smaller, `keep` the first reads after a restore faster; by default as `capsid run --page-cache` says"
    )]
    page_cache: Option<PageCache>,

    #[arg(
        long,
        help = "Return once the sandbox runs again; until the checkpoint is ready, it can only be forked, on the same worker"
    )]
    no_wait_sealed: bool,

    #[command(flatten)]
    wait: WaitArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct RestoreArgs {
    target: Selector,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Checkpoint(command) => run_checkpoint(command, client, output).await?,
        Command::Restore(args) => {
            let request_id = args.request.announce("restore", output);
            let timeout = args.timeout.or(RESTORE_TIMEOUT);
            let restored = resume(client, &args.target, request_id, timeout).await?;
            output.line(&restored, restored.operation.instance)?;
        }
        Command::Fork(args) => fork::run_sandbox(client, args, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn run_checkpoint(command: CheckpointCommand, client: &Client, output: Output) -> Result<()> {
    match command {
        CheckpointCommand::Create(args) => {
            let request = CreateRequest {
                request_id: args.request.announce("checkpoint creation", output),
                instance: args.instance.to_string(),
                name: args.name,
                keep_running: args.keep_running,
                page_cache: args.page_cache,
            };
            let until = if args.no_wait_sealed {
                Until::Forkable
            } else {
                Until::Ready
            };
            let record = match args.wait.or(CREATE_TIMEOUT) {
                Some(timeout) => capture(client, &request, until, timeout).await?,
                None => client.post(route::CHECKPOINTS, &request).await?,
            };
            output.line(&record, record.id)?;
        }
        CheckpointCommand::Ls => list(client, output).await?,
        CheckpointCommand::Inspect(args) => {
            let record: Checkpoint = client.get(&route::checkpoint(&args.target)).await?;
            output.describe(&record)?;
        }
        CheckpointCommand::Fork(args) => fork::run_checkpoint(client, args, output).await?,
        CheckpointCommand::Export { target, wait } => {
            let mut record: Checkpoint = client
                .post_empty(&route::checkpoint_export(&target))
                .await?;
            if let Some(timeout) = wait.or(EXPORT_TIMEOUT) {
                record = exported(client, &record, timeout).await?;
            }

            output.line(&record, record.id)?;
        }
        CheckpointCommand::Share { target, with } => {
            let request = ShareRequest {
                shared: with == Audience::Subtree,
            };
            let record: Checkpoint = client
                .post(&route::checkpoint_share(&target), &request)
                .await?;
            output.line(&record, record.id)?;
        }
        CheckpointCommand::Rm {
            target,
            wait,
            request,
        } => {
            let request_id = request.announce("checkpoint removal", output);
            let record = discard(client, &target, request_id, wait.or(REMOVE_TIMEOUT)).await?;
            output.line(&record, record.id)?;
        }
    }
    Ok(())
}

// How far a capture is waited for.
#[derive(Clone, Copy)]
pub(crate) enum Until {
    // Forks can start beside the source, while the checkpoint is being sealed.
    Forkable,

    // It is stored, and good for anything.
    Ready,
}

// Captures a checkpoint of a running instance, which stops it unless the
// request keeps it running.
pub(crate) async fn capture(
    client: &Client,
    request: &CreateRequest,
    until: Until,
    timeout: Duration,
) -> Result<Checkpoint> {
    let record: Checkpoint = client.post(route::CHECKPOINTS, request).await?;
    let record = settle(
        client,
        record,
        request.request_id,
        timeout,
        |state| match state {
            State::Creating | State::Captured => false,
            State::Sealing => matches!(until, Until::Forkable),
            _ => true,
        },
    )
    .await?;
    if let State::Failed { error, .. } = record.state {
        return Err(Error::internal(error));
    }
    Ok(record)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let records: Vec<Checkpoint> = client.list(route::CHECKPOINTS).await?;
    let mut table = Table::listing(client, "ID\tNAME\tSTATE\tINSTANCE\tBYTES").await?;
    for record in &records {
        table.project_row(
            record.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                record.id,
                or_dash(record.name.as_ref()),
                state_name(&record.state),
                record.instance,
                stored_bytes(record)
            ),
        );
    }

    output.table(&records, table)?;
    Ok(())
}

async fn exported(client: &Client, record: &Checkpoint, timeout: Duration) -> Result<Checkpoint> {
    let path = route::checkpoint(record.id);
    wait::until_changed(
        client,
        timeout,
        async || {
            let record: Checkpoint = client.get(&path).await?;
            Ok((record.export == Some(Export::Ready)).then_some(record))
        },
        || "the checkpoint is still being exported; run the export again to wait".into(),
    )
    .await
}

// Without `wait`, answers once the removal is accepted.
pub(crate) async fn discard(
    client: &Client,
    target: impl Display,
    request_id: RequestId,
    wait: Option<Duration>,
) -> Result<Checkpoint> {
    let request = IdempotentRequest { request_id };
    let record: Checkpoint = client
        .post(&route::checkpoint_remove(target), &request)
        .await?;
    let Some(timeout) = wait else {
        return Ok(record);
    };
    settle(client, record, request_id, timeout, |state| {
        !matches!(state, State::Deleting)
    })
    .await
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
    wait::until_changed(
        client,
        timeout,
        async || {
            let record: Checkpoint = observed.next().await?;
            Ok(settled(&record.state).then_some(record))
        },
        || pending(request),
    )
    .await
}

// Starts the checkpoint's instance again from it, and waits until it runs.
async fn resume(
    client: &Client,
    target: impl Display,
    request_id: RequestId,
    timeout: Duration,
) -> Result<RestoreReply> {
    let request = IdempotentRequest { request_id };
    let first: RestoreReply = client
        .post(&route::checkpoint_restore(target), &request)
        .await?;
    let checkpoint = route::checkpoint(first.checkpoint.id);
    let operation = route::operation(first.operation.id);
    let mut current = Some(first);
    wait::until_changed(
        client,
        timeout,
        async || {
            let reply = match current.take() {
                Some(reply) => reply,
                None => RestoreReply {
                    checkpoint: client.get(&checkpoint).await?,
                    operation: client.get(&operation).await?,
                },
            };
            restored(reply)
        },
        || pending(request.request_id),
    )
    .await
}

// The checkpoint once it stays as it is.
pub(crate) fn progress(record: Checkpoint) -> Result<Progress<Checkpoint>> {
    let status = match record.state {
        State::Creating | State::Captured => "capturing the sandbox",
        State::Sealing => "storing the checkpoint",
        State::Deleting => "removing the checkpoint",
        State::Failed { error, .. } => return Err(Error::internal(error)),
        State::Ready | State::Restoring { .. } | State::Deleted => {
            return Ok(Progress::Done(record));
        }
    };
    Ok(Progress::Pending(status.into()))
}

// The reply once the sandbox runs from the checkpoint.
pub(crate) fn restored(reply: RestoreReply) -> Result<Option<RestoreReply>> {
    match &reply.operation.state {
        OperationState::Failed { reason, category } => Err(Error::failure(
            category.unwrap_or(Category::Internal),
            reason.clone(),
        )),
        OperationState::Complete if !restoring(&reply) => Ok(Some(reply)),
        _ => Ok(None),
    }
}

fn restoring(reply: &RestoreReply) -> bool {
    matches!(
        reply.checkpoint.state,
        State::Restoring { attempt, .. } if attempt == reply.operation.attempt
    )
}

fn pending(request: RequestId) -> String {
    format!("checkpoint operation remains pending; retry with --request-id {request}")
}

// A captured checkpoint still waits for its source to be cleaned up.
fn state_name(state: &State) -> &'static str {
    match state {
        State::Captured => "cleanup",
        state => state.kind().as_str(),
    }
}

fn stored_bytes(record: &Checkpoint) -> u64 {
    record.manifest.as_ref().map_or(0, Manifest::size_bytes)
}
