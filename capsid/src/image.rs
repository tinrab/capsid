use std::{io::Write, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::Category;
use capsid_error::{Error, Result};
use capsid_model::{
    IMAGE_ALIAS, RegistryReference, RequestId, Runtime,
    api::{CacheUsage, CommitRequest, ShareRequest, route},
    image::{
        Availability, CatalogEntry, ImageInspection, ImportRequest, Preparation, PushReceipt,
        PushRequest, State as PreparationState,
        prune::{self, PruneOperation, PruneRequest},
        pull::{self, PullOperation, PullRequest},
    },
    project::Share,
};
use clap::{Args, Subcommand};

use crate::{
    cli::RequestArgs,
    output,
    project::{self, ProjectNames},
    wait,
};

const PULL_TIMEOUT: Duration = Duration::from_secs(420);

const PREPARATION_TIMEOUT: Duration = Duration::from_secs(240);

const PRUNE_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(subcommand)]
    Image(ImageCommand),

    Pull(PullArgs),

    // Saves a running Firecracker sandbox's changes as an image with its
    // command, working directory, and user; the environment stays the base
    // image's.
    Commit(CommitArgs),
}

#[derive(Args)]
pub(crate) struct CommitArgs {
    sandbox: String,

    name: String,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct PullArgs {
    image: RegistryReference,

    #[arg(long, default_value = "firecracker")]
    runtime: Runtime,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum ImageCommand {
    Import {
        archive: PathBuf,

        #[arg(long)]
        name: String,

        #[arg(long)]
        reference: Option<String>,

        #[arg(long, default_value = "firecracker")]
        runtime: Runtime,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect {
        name: String,
    },

    // Writes an image's source, an OCI layout tar that `image import` and
    // `docker load` read, to a new file.
    Export {
        name: String,

        file: PathBuf,
    },

    // Pushes an image to a registry tag, with the project's login for that
    // registry.
    Push {
        name: String,

        reference: RegistryReference,
    },

    // Shares a name of the selected project with the projects below it, or
    // with every project, which takes a cluster admin; `private` stops sharing.
    Share {
        name: String,

        #[arg(long, default_value = "subtree")]
        with: Share,
    },

    Usage,

    Prune {
        #[arg(long)]
        all: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Pull(args) => pull(client, args, json).await?,
        Command::Image(command) => image(client, command, json).await?,
        Command::Commit(args) => commit(client, args, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn commit(client: &Client, args: CommitArgs, json: bool) -> Result<()> {
    let request = CommitRequest {
        request_id: args.request.announce("commit", json),
        name: args.name,
    };
    let preparation: Preparation = client
        .post(&route::instance_commit(&args.sandbox), &request)
        .await?;
    if !json {
        eprintln!(
            "image preparation {} attempt {}",
            preparation.id, preparation.attempt
        );
    }

    let preparation = wait_preparation(client, preparation, json).await?;
    output::show(json, &preparation, |out| writeln!(out, "{}", request.name))?;
    Ok(())
}

async fn pull(client: &Client, args: PullArgs, json: bool) -> Result<()> {
    let request = PullRequest {
        request_id: args.request.announce("pull", json),
        reference: args.image,
        runtime: args.runtime,
        project: None,
    };
    let first = client.post(route::IMAGE_PULLS, &request).await?;
    let path = route::image_pull(request.request_id);
    let mut observed = wait::Observed::new(client, path, first);
    let mut previous = String::new();
    let operation = wait::until(
        PULL_TIMEOUT,
        async || {
            let operation: PullOperation = observed.next().await?;
            let stage = pull_stage(&operation.state);
            if stage != previous {
                if !json {
                    eprintln!("pull {}: {stage}", request.request_id);
                }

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

    output::show(json, &operation, |out| {
        writeln!(out, "{}", request.reference)
    })?;
    Ok(())
}

fn pull_stage(state: &pull::State) -> String {
    match state {
        pull::State::Queued {
            reason: Some(reason),
        } => format!("queued: {reason}"),
        pull::State::Queued { reason: None } => "queued".into(),
        pull::State::Resolving => "resolving".into(),
        pull::State::Transferring => "transferring".into(),
        pull::State::Preparing => "preparing".into(),
        pull::State::Ready => "ready".into(),
        pull::State::Failed { .. } => "failed".into(),
    }
}

async fn image(client: &Client, command: ImageCommand, json: bool) -> Result<()> {
    match command {
        ImageCommand::Import {
            archive,
            name,
            reference,
            runtime,
            request,
        } => {
            let request = Import {
                request_id: request.announce("image import", json),
                archive,
                name,
                reference,
                runtime,
            };
            import(client, request, json).await?;
        }
        ImageCommand::Export { name, file } => {
            let digest = client.export_image(&name, &file).await?;
            output::show(json, &digest, |out| writeln!(out, "{digest}"))?;
        }
        ImageCommand::Push { name, reference } => {
            let receipt: PushReceipt = client
                .post(route::IMAGE_PUSHES, &PushRequest { name, reference })
                .await?;
            output::show(json, &receipt, |out| {
                writeln!(out, "{}@{}", receipt.reference, receipt.manifest)
            })?;
        }
        ImageCommand::Ls => {
            let images: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
            let projects = project::column(client).await?;
            let projects = projects.as_ref();
            output::show(json, &images, |out| {
                writeln!(
                    out,
                    "{}NAME\tRUNTIME\tSTATE\tPREPARATION\tFROM",
                    ProjectNames::header(projects)
                )?;
                for entry in &images {
                    writeln!(
                        out,
                        "{}{}\t{}\t{}\t{}\t{}",
                        ProjectNames::cell(projects, entry.project),
                        entry.name,
                        entry.preparation.request.runtime,
                        preparation_name(&entry.preparation.state),
                        entry.preparation.id,
                        if entry.shared { "shared" } else { "project" }
                    )?;
                }
                Ok(())
            })?;
        }
        ImageCommand::Inspect { name } => {
            let image: ImageInspection = client.get(&image_route(&name)?).await?;
            output::describe(json, &image)?;
        }
        ImageCommand::Share { name, with } => {
            let request = ShareRequest {
                name: Some(name),
                share: with,
            };
            let image: ImageInspection = client.post(route::IMAGE_SHARES, &request).await?;
            output::describe(json, &image)?;
        }
        ImageCommand::Usage => {
            let usage: CacheUsage = client.get(route::CACHE).await?;
            output::show(json, &usage, |out| {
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
        }
        ImageCommand::Prune { all, request } => {
            let request = PruneRequest {
                request_id: request.announce("cache prune", json),
                all,
            };
            let operation: PruneOperation = client.post(route::CACHE_PRUNES, &request).await?;
            let operation = wait_prune(client, operation, request.request_id).await?;
            let prune::State::Complete {
                images,
                artifacts,
                reclaimed_bytes,
            } = &operation.state
            else {
                return Err(Error::internal("cache prune ended without completing"));
            };
            output::show(json, &operation, |out| {
                writeln!(
                    out,
                    "removed {images} images and {artifacts} artifacts; reclaimed {reclaimed_bytes} bytes"
                )
            })?;
        }
    }
    Ok(())
}

async fn wait_prune(
    client: &Client,
    operation: PruneOperation,
    request: RequestId,
) -> Result<PruneOperation> {
    let path = route::cache_prune(request);
    let mut observed = wait::Observed::new(client, path, operation);
    wait::until(
        PRUNE_TIMEOUT,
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

fn preparation_name(state: &PreparationState) -> &'static str {
    match state {
        PreparationState::Queued => "queued",
        PreparationState::Preparing { .. } => "preparing",
        PreparationState::Ready { .. } => "ready",
        PreparationState::Failed { .. } => "failed",
        PreparationState::Unknown { .. } => "unknown",
    }
}

pub(crate) struct Import {
    pub(crate) request_id: RequestId,
    pub(crate) archive: PathBuf,
    pub(crate) name: String,
    pub(crate) reference: Option<String>,
    pub(crate) runtime: Runtime,
}

// Uploads an OCI archive or layout and waits until the image is prepared.
pub(crate) async fn import(client: &Client, import: Import, json: bool) -> Result<()> {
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
    if !json {
        eprintln!(
            "image preparation {} attempt {}",
            preparation.id, preparation.attempt
        );
    }

    let preparation = wait_preparation(client, preparation, json).await?;
    output::show(json, &preparation, |out| writeln!(out, "{}", request.name))?;
    Ok(())
}

async fn wait_preparation(
    client: &Client,
    preparation: Preparation,
    json: bool,
) -> Result<Preparation> {
    let id = preparation.id;
    let path = route::image_preparation(id);
    let mut observed = wait::Observed::new(client, path, preparation);
    let mut previous = String::new();
    wait::until(
        PREPARATION_TIMEOUT,
        async || {
            let preparation = observed.next().await?;
            let progress = match &preparation.state {
                PreparationState::Preparing { stage } => stage.as_str(),
                state => preparation_name(state),
            };
            if progress != previous {
                if !json {
                    eprintln!("image preparation {id}: {progress}");
                }

                previous = progress.to_owned();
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

fn image_route(name: &str) -> Result<String> {
    if IMAGE_ALIAS.validate(name).is_ok() {
        return Ok(route::image(name));
    }

    let reference = name
        .parse::<RegistryReference>()
        .map_err(|error| Error::invalid("invalid image name or reference").with_source(error))?;
    Ok(route::image(reference))
}
