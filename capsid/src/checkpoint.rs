use std::{fmt::Display, io::Write, num::NonZeroU16, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{Category, ErrorReport, diagnostic};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, OperationState, RequestId, Selector,
    api::{Creation, route},
    checkpoint::{
        Checkpoint, CreateRequest, Export, ForkRequest, Manifest, PageCache, RestoreReply,
        ShareRequest, State,
    },
};
use clap::{Args, Subcommand};

use crate::{
    cli::{PlacementArgs, RequestArgs, TargetArgs, TimeoutArgs, WaitArgs},
    dataset::Audience,
    gradual,
    instance::{self, Change},
    output::{Output, Table, or_dash},
    wait,
};

pub(crate) const CREATE_TIMEOUT: Duration = Duration::from_secs(300);

pub(crate) const REMOVE_TIMEOUT: Duration = Duration::from_secs(30);

pub(crate) const RESTORE_TIMEOUT: Duration = Duration::from_secs(300);

const EXPORT_TIMEOUT: Duration = Duration::from_secs(600);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Checkpoints of Firecracker sandboxes: their memory and disks, to resume from later or to copy"
    )]
    Checkpoint(CheckpointCommand),

    #[command(about = "Start a stopped sandbox again where its checkpoint left it")]
    Restore(RestoreArgs),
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
    Fork(ForkArgs),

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
pub(crate) struct ForkArgs {
    target: Selector,

    #[arg(
        long = "name",
        required = true,
        help = "The new sandbox's name; repeat it to start several, which all start or none"
    )]
    names: Vec<Name>,

    #[arg(
        long,
        value_name = "N",
        help = "Start N forks, named after the one `--name` with -1 to -N added"
    )]
    count: Option<NonZeroU16>,

    #[arg(
        long,
        help = "Start the forks that have room, and the others as sandboxes stop or sleep; those that run stay, also when another fails or the command is interrupted"
    )]
    gradually: bool,

    #[command(flatten)]
    placement: PlacementArgs,

    #[arg(
        long,
        help = "Any online worker that can restore the checkpoint; by default a fork starts beside its source"
    )]
    anywhere: bool,

    #[arg(
        long,
        help = "A private network the forks join in the source's place, providing its services; by default they only call the source's"
    )]
    network: Option<Selector>,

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
        CheckpointCommand::Fork(args) => fork(client, args, output).await?,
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

fn fork_names(names: Vec<Name>, count: Option<NonZeroU16>) -> Result<Vec<Name>> {
    let Some(count) = count else {
        return Ok(names);
    };
    let [name] = names.as_slice() else {
        return Err(Error::invalid("--count takes one --name"));
    };
    (1..=count.get())
        .map(|number| Ok(format!("{name}-{number}").parse()?))
        .collect()
}

async fn fork(client: &Client, args: ForkArgs, output: Output) -> Result<()> {
    let placement = (args.anywhere || !args.placement.is_empty())
        .then(|| args.placement.rules())
        .transpose()?;
    let request = ForkRequest {
        request_id: args.request.announce("fork", output),
        names: fork_names(args.names, args.count)?,
        placement,
        network: args.network.as_ref().map(Selector::to_string),
        queued: args.gradually,
    };
    let creations = if args.gradually {
        gradual::start_forks(client, &args.target, &request, output).await?
    } else {
        start_forks(client, &args.target, &request, output).await?
    };
    output.show(&creations, |out| {
        for creation in &creations {
            writeln!(out, "{}", creation.instance.spec.name)?;
        }
        Ok(())
    })?;
    Ok(())
}

// Starts every fork and waits until they run, or leaves none.
pub(crate) async fn start_forks(
    client: &Client,
    target: impl Display,
    request: &ForkRequest,
    output: Output,
) -> Result<Vec<Creation>> {
    let creations: Vec<Creation> = client
        .post(&route::checkpoint_fork(target), request)
        .await?;
    if let Err(error) = wait_forks(client, &creations, output).await {
        discard_forks(client, &creations, output).await;
        return Err(error);
    }
    Ok(creations)
}

// A fork on another worker waits while the checkpoint travels there through
// the controllers.
async fn wait_forks(client: &Client, creations: &[Creation], output: Output) -> Result<()> {
    for creation in creations {
        instance::wait_operation_for(client, creation.operation.clone(), RESTORE_TIMEOUT, output)
            .await?;
    }
    Ok(())
}

// Every fork runs or none is left, also when one of them fails to start.
async fn discard_forks(client: &Client, creations: &[Creation], output: Output) {
    for creation in creations {
        let id = creation.instance.id;
        // One that failed to start has nothing to stop.
        let _ = instance::change(client, id, Change::Stop, RequestId::new(), None, output).await;
        let removed =
            instance::change(client, id, Change::Remove, RequestId::new(), None, output).await;
        if let Err(error) = removed {
            diagnostic::warning!(
                "fork {} is left: {}",
                creation.instance.spec.name,
                error.report()
            );
        }
    }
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
pub(crate) async fn resume(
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
    .await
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
