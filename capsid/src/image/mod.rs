pub(crate) mod steps;

use std::{fmt, io::Write, path::PathBuf, process::ExitCode, str::FromStr, time::Duration};

use capsid_client::Client;
use capsid_core::{Category, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::{
    IMAGE_ALIAS, RegistryReference, RequestId, Runtime, Selector,
    api::{CacheUsage, CommitRequest, route},
    image::{
        Availability, CatalogEntry, ImageInspection, ImportRequest, Preparation, PushReceipt,
        PushRequest, ShareRequest, State as PreparationState,
        prune::{self, PruneOperation, PruneRequest},
        pull::{self, PullOperation, PullRequest},
    },
    project::Share,
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TimeoutArgs},
    output::{Output, Table},
    runtime, wait,
};

// The daemon itself ends a pull that is too slow for its size.
pub(crate) const PULL_TIMEOUT: Duration = Duration::from_hours(1);

pub(crate) const PREPARATION_TIMEOUT: Duration = Duration::from_secs(240);

const PRUNE_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Images in the catalog, and the cache of what workers prepared from them"
    )]
    Image(ImageCommand),

    #[command(about = "Pull an image from a registry and prepare it for a runtime")]
    Pull(PullArgs),

    #[command(
        about = "Save a running Firecracker or gVisor sandbox's changes as an image with its command, working directory, and user; the environment stays the base image's"
    )]
    Commit(CommitArgs),
}

#[derive(Args)]
pub(crate) struct CommitArgs {
    sandbox: Selector,

    name: String,

    #[arg(
        long,
        help = "The runtime to prepare the image for; the sandbox's own by default"
    )]
    runtime: Option<Runtime>,

    #[arg(
        long,
        help = "Keep the base image's command, working directory, and user instead of the sandbox's"
    )]
    base_process: bool,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct PullArgs {
    image: RegistryReference,

    #[arg(
        long,
        help = "The runtime to prepare the image for; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct ImportArgs {
    archive: PathBuf,

    #[arg(long, help = "The name to import the image under")]
    name: String,

    #[arg(long, help = "The image to take from an archive with several")]
    reference: Option<String>,

    #[arg(
        long,
        help = "The runtime to prepare the image for; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum ImageCommand {
    #[command(about = "Import an OCI layout archive under a name")]
    Import(ImportArgs),

    #[command(about = "List the images")]
    Ls,

    #[command(about = "Show an image")]
    Inspect { name: ImageName },

    #[command(
        about = "Write an image's source, an OCI layout tar that `image import` and `docker load` read, to a new file"
    )]
    Export { name: ImageName, file: PathBuf },

    #[command(
        about = "Push an image to a registry tag, with the project's login for that registry"
    )]
    Push {
        name: ImageName,

        reference: RegistryReference,
    },

    #[command(
        about = "Share a name of the selected project with the projects below it, or with every project, which takes a cluster admin; `private` stops sharing"
    )]
    Share {
        name: ImageName,

        #[arg(long, default_value = "subtree", help = "Who may use the name")]
        with: Share,
    },

    #[command(
        about = "Run each step of a file that no image holds yet, on the image of the step before, and save it as `step-<key>`, then print the last step's image"
    )]
    BuildSteps(steps::BuildStepsArgs),

    #[command(about = "Show how much of the image cache is in use")]
    Usage,

    #[command(about = "Remove the images that nothing uses and no name points to")]
    Prune {
        #[arg(long, help = "Remove the named images that nothing uses too")]
        all: bool,

        #[command(flatten)]
        timeout: TimeoutArgs,

        #[command(flatten)]
        request: RequestArgs,
    },
}

// An image in the catalog: an alias, or the canonical form of the registry
// reference it was pulled from.
#[derive(Debug, Clone)]
pub(crate) struct ImageName(String);

impl FromStr for ImageName {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self> {
        if IMAGE_ALIAS.validate(value).is_ok() {
            return Ok(Self(value.to_owned()));
        }

        let reference = value.parse::<RegistryReference>().map_err(|error| {
            Error::invalid("invalid image name or reference").with_source(error)
        })?;
        Ok(Self(reference.to_string()))
    }
}

impl fmt::Display for ImageName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Pull(args) => {
            let request_id = args.request.announce("pull", output);
            let timeout = args.timeout.or(PULL_TIMEOUT);
            let runtime = runtime::choose(client, args.runtime, false).await?;
            let pulled = fetch(client, &args.image, runtime, request_id, timeout, output).await?;
            output.line(&pulled, &args.image)?;
        }
        Command::Commit(args) => commit(client, args, output).await?,
        Command::Image(ImageCommand::Import(args)) => {
            let runtime = runtime::choose(client, args.runtime, false).await?;
            let request = Import {
                request_id: args.request.announce("image import", output),
                archive: args.archive,
                name: args.name,
                reference: args.reference,
                runtime,
                timeout: args.timeout.or(PREPARATION_TIMEOUT),
            };
            import(client, request, output).await?;
        }
        Command::Image(ImageCommand::Ls) => list(client, output).await?,
        Command::Image(ImageCommand::Inspect { name }) => {
            let image: ImageInspection = client.get(&route::image(&name)).await?;
            output.describe(&image)?;
        }
        Command::Image(ImageCommand::Export { name, file }) => {
            let digest = client.export_image(&name.0, &file).await?;
            output.line(&digest, &digest)?;
        }
        Command::Image(ImageCommand::Push { name, reference }) => {
            push(client, name.0, reference, output).await?;
        }
        Command::Image(ImageCommand::Share { name, with }) => {
            let request = ShareRequest {
                name: name.0,
                share: with,
            };
            let image: ImageInspection = client.post(route::IMAGE_SHARES, &request).await?;
            output.line(&image, &request.name)?;
        }
        Command::Image(ImageCommand::BuildSteps(args)) => {
            steps::build_steps(client, args, output).await?;
        }
        Command::Image(ImageCommand::Usage) => usage(client, output).await?,
        Command::Image(ImageCommand::Prune {
            all,
            timeout,
            request,
        }) => {
            let request = PruneRequest {
                request_id: request.announce("cache prune", output),
                all,
            };
            prune(client, &request, timeout.or(PRUNE_TIMEOUT), output).await?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn commit(client: &Client, args: CommitArgs, output: Output) -> Result<()> {
    let request = CommitRequest {
        request_id: args.request.announce("commit", output),
        name: args.name,
        runtime: args.runtime,
        base_process: args.base_process,
    };
    let preparation: Preparation = client
        .post(&route::instance_commit(&args.sandbox), &request)
        .await?;
    output.progress(format_args!(
        "image preparation {} attempt {}",
        preparation.id, preparation.attempt
    ));
    let timeout = args.timeout.or(PREPARATION_TIMEOUT);
    let preparation = wait_preparation(client, preparation, timeout, output).await?;
    output.line(&preparation, &request.name)?;
    Ok(())
}

// Pulls an image into the project and waits until it is prepared.
pub(crate) async fn fetch(
    client: &Client,
    reference: &RegistryReference,
    runtime: Runtime,
    request_id: RequestId,
    timeout: Duration,
    output: Output,
) -> Result<PullOperation> {
    let request = PullRequest {
        request_id,
        reference: reference.clone(),
        runtime,
    };
    let first = client.post(route::IMAGE_PULLS, &request).await?;
    let path = route::image_pull(request.request_id);
    let mut observed = wait::Observed::new(client, path, first);
    let mut previous = String::new();
    let operation = wait::until(
        timeout,
        async || {
            let operation: PullOperation = observed.next().await?;
            let stage = pull_stage(&operation);
            if stage != previous {
                output.progress(format_args!("pull {}: {stage}", request.request_id));
                previous = stage;
            }

            match &operation.state {
                pull::State::Ready => Ok(Some(operation)),
                pull::State::Failed { reason, category } => Err(Error::failure(
                    Category::from(*category),
                    category.diagnostic("image acquisition", reason),
                )),
                _ => Ok(None),
            }
        },
        || {
            format!(
                "pull {} is still pending; retry with the same --request-id",
                request.request_id
            )
        },
    )
    .await?;
    let id = operation
        .preparation
        .ok_or_else(|| Error::internal("completed pull is missing its preparation"))?;
    let preparation: Preparation = client.get(&route::image_preparation(id)).await?;
    if preparation.availability == Availability::Evicted {
        return Err(Error::conflict(
            "this pull completed but its cache was evicted; use a new request ID to prepare it again",
        ));
    }

    Ok(operation)
}

fn pull_stage(operation: &PullOperation) -> String {
    match &operation.state {
        pull::State::Queued {
            reason: Some(reason),
        } => format!("queued: {reason}"),
        pull::State::Queued { reason: None } => "queued".into(),
        pull::State::Resolving => "resolving".into(),
        pull::State::Transferring => {
            let bytes: u64 = operation
                .selection
                .iter()
                .flat_map(|selection| &selection.objects)
                .map(|object| object.bytes)
                .sum();
            format!("transferring {} MiB", bytes.div_ceil(MIB))
        }
        pull::State::Preparing => "preparing".into(),
        pull::State::Ready => "ready".into(),
        pull::State::Failed { .. } => "failed".into(),
    }
}

pub(crate) async fn push(
    client: &Client,
    name: String,
    reference: RegistryReference,
    output: Output,
) -> Result<()> {
    let receipt: PushReceipt = client
        .post(route::IMAGE_PUSHES, &PushRequest { name, reference })
        .await?;
    show_receipt(&receipt, output)
}

// Prints where a push of an image, a bundle, or a script went.
pub(crate) fn show_receipt(receipt: &PushReceipt, output: Output) -> Result<()> {
    output.line(
        receipt,
        format_args!("{}@{}", receipt.reference, receipt.manifest),
    )?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let images: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
    let mut table = Table::listing(client, "NAME\tRUNTIME\tSTATE\tPREPARATION\tFROM").await?;
    for entry in &images {
        table.project_row(
            entry.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                entry.name,
                entry.preparation.request.runtime,
                entry.preparation.state.kind(),
                entry.preparation.id,
                if entry.shared { "shared" } else { "project" }
            ),
        );
    }

    output.table(&images, table)?;
    Ok(())
}

async fn usage(client: &Client, output: Output) -> Result<()> {
    let usage: CacheUsage = client.get(route::CACHE).await?;
    output.show(&usage, |out| {
        writeln!(
            out,
            "{} bytes stored, {} reserved, limit {}, {} leases",
            usage.used_bytes, usage.reserved_bytes, usage.limit_bytes, usage.leases
        )?;
        writeln!(
            out,
            "{} boot snapshots, {} bytes",
            usage.snapshots, usage.snapshot_bytes
        )
    })?;
    Ok(())
}

async fn prune(
    client: &Client,
    request: &PruneRequest,
    timeout: Duration,
    output: Output,
) -> Result<()> {
    let operation: PruneOperation = client.post(route::CACHE_PRUNES, request).await?;
    let operation = wait_prune(client, operation, request.request_id, timeout).await?;
    let prune::State::Complete {
        images,
        artifacts,
        reclaimed_bytes,
    } = &operation.state
    else {
        return Err(Error::internal("cache prune ended without completing"));
    };
    output.line(
        &operation,
        format_args!(
            "removed {images} images and {artifacts} artifacts; reclaimed {reclaimed_bytes} bytes"
        ),
    )?;
    Ok(())
}

async fn wait_prune(
    client: &Client,
    operation: PruneOperation,
    request: RequestId,
    timeout: Duration,
) -> Result<PruneOperation> {
    let path = route::cache_prune(request);
    let mut observed = wait::Observed::new(client, path, operation);
    wait::until(
        timeout,
        async || {
            let operation = observed.next().await?;
            match &operation.state {
                prune::State::Complete { .. } => Ok(Some(operation)),
                prune::State::Failed { reason } => Err(Error::internal(reason.clone())),
                prune::State::Running { .. } => Ok(None),
            }
        },
        || format!("cache prune {request} is still pending; retry with the same --request-id"),
    )
    .await
}

pub(crate) struct Import {
    pub(crate) request_id: RequestId,

    pub(crate) archive: PathBuf,

    pub(crate) name: String,

    pub(crate) reference: Option<String>,

    pub(crate) runtime: Runtime,

    pub(crate) timeout: Duration,
}

// Uploads an OCI archive or layout and waits until the image is prepared.
pub(crate) async fn import(client: &Client, import: Import, output: Output) -> Result<()> {
    let archive = client.upload_image(&import.archive).await?;
    let request = ImportRequest {
        request_id: import.request_id,
        archive,
        name: import.name,
        reference: import.reference,
        manifest: None,
        runtime: import.runtime,
    };
    let preparation: Preparation = client.post(route::IMAGE_IMPORTS, &request).await?;
    output.progress(format_args!(
        "image preparation {} attempt {}",
        preparation.id, preparation.attempt
    ));
    let preparation = wait_preparation(client, preparation, import.timeout, output).await?;
    output.line(&preparation, &request.name)?;
    Ok(())
}

pub(crate) async fn wait_preparation(
    client: &Client,
    preparation: Preparation,
    timeout: Duration,
    output: Output,
) -> Result<Preparation> {
    let id = preparation.id;
    let path = route::image_preparation(id);
    let mut observed = wait::Observed::new(client, path, preparation);
    let mut previous = String::new();
    wait::until(
        timeout,
        async || {
            let preparation = observed.next().await?;
            let progress = match &preparation.state {
                PreparationState::Preparing { stage } => stage.as_str(),
                state => state.kind().as_str(),
            };
            if progress != previous {
                output.progress(format_args!("image preparation {id}: {progress}"));
                progress.clone_into(&mut previous);
            }

            match &preparation.state {
                PreparationState::Ready { .. } if preparation.availability == Availability::Evicted => {
                    Err(Error::conflict(
                        "this import completed but its cache was evicted; use a new request ID to prepare it again",
                    ))
                }
                PreparationState::Ready { .. } => Ok(Some(preparation)),
                PreparationState::Failed { reason, category } => Err(Error::failure(
                    Category::from(*category),
                    category.diagnostic("image preparation", reason),
                )),
                PreparationState::Unknown { reason } => Err(Error::internal(reason.clone())),
                _ => Ok(None),
            }
        },
        || format!("preparation {id} is still pending; inspect the image before retrying"),
    )
    .await
}
