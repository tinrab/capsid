use std::{io::Write, path::PathBuf, process::ExitCode, time::Duration};

use cell::{
    client::Client,
    error::{Error, Result},
    preparation::{
        Availability, CatalogEntry, ImageInspection, ImportRequest, Preparation, PreparationState,
    },
    pruning::{PruneOperation, PruneRequest, PruneState},
    pull::{PullOperation, PullRequest, PullState},
    storage::CacheUsage,
};
use cell_model::{Category, IMAGE_ALIAS, RequestId, Runtime, api::route};
use cell_registry::RegistryReference;
use clap::{Args, Subcommand};

use crate::{cli::RequestArgs, output, wait};

const PULL_TIMEOUT: Duration = Duration::from_secs(420);

const PREPARATION_TIMEOUT: Duration = Duration::from_secs(240);

const PRUNE_TIMEOUT: Duration = Duration::from_secs(180);

#[derive(Subcommand)]
pub(crate) enum Command {
    Image {
        #[command(subcommand)]
        command: ImageCommand,
    },

    Pull(PullArgs),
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

    Usage,

    Prune {
        #[arg(long)]
        all: bool,

        #[command(flatten)]
        request: RequestArgs,
    },
}

pub(crate) async fn run(client: &Client, command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Pull(args) => pull(client, args, json).await?,
        Command::Image { command } => image(client, command, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn pull(client: &Client, args: PullArgs, json: bool) -> Result<()> {
    let request = PullRequest {
        request_id: args.request.announce("pull", json),
        reference: args.image,
        runtime: args.runtime,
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
                eprintln!("pull {}: {stage}", request.request_id);
                previous = stage;
            }

            match &operation.state {
                PullState::Ready => Ok(Some(operation)),
                PullState::Failed { reason, category } => Err(Error::new(
                    Category::from_failure(*category),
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
    let preparation: Preparation = client
        .get(&route::image_preparation(id))
        .await?;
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

fn pull_stage(state: &PullState) -> String {
    match state {
        PullState::Queued {
            reason: Some(reason),
        } => format!("queued: {reason}"),
        PullState::Queued { reason: None } => "queued".into(),
        PullState::Resolving => "resolving".into(),
        PullState::Transferring => "transferring".into(),
        PullState::Preparing => "preparing".into(),
        PullState::Ready => "ready".into(),
        PullState::Failed { .. } => "failed".into(),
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
            let request_id = request.announce("image import", json);
            let archive = client.upload_image(&archive).await?;
            let request = ImportRequest {
                request_id,
                archive,
                name,
                reference,
                runtime,
            };
            let preparation: Preparation = client.post(route::IMAGE_IMPORTS, &request).await?;
            if !json {
                eprintln!(
                    "image preparation {} attempt {}",
                    preparation.id, preparation.attempt
                );
            }

            let preparation = wait_preparation(client, preparation).await?;
            output::show(json, &preparation, |out| writeln!(out, "{}", request.name))?;
        }
        ImageCommand::Ls => {
            let images: Vec<CatalogEntry> = client.get(route::IMAGE_CATALOG).await?;
            output::show(json, &images, |out| {
                writeln!(out, "NAME\tRUNTIME\tSTATE\tPREPARATION")?;
                for entry in &images {
                    writeln!(
                        out,
                        "{}\t{}\t{}\t{}",
                        entry.name,
                        entry.preparation.request.runtime,
                        preparation_name(&entry.preparation.state),
                        entry.preparation.id
                    )?;
                }
                Ok(())
            })?;
        }
        ImageCommand::Inspect { name } => {
            let image: ImageInspection = client.get(&image_route(&name)?).await?;
            output::print_json(&image)?;
        }
        ImageCommand::Usage => {
            let usage: CacheUsage = client.get(route::CACHE).await?;
            output::show(json, &usage, |out| {
                writeln!(
                    out,
                    "{} bytes stored, {} reserved, limit {}, {} leases",
                    usage.used_bytes, usage.reserved_bytes, usage.limit_bytes, usage.leases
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
            let PruneState::Complete {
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
                PruneState::Complete { .. } => Ok(Some(operation)),
                PruneState::Failed { reason } => Err(Error::internal(reason.clone())),
                PruneState::Running { .. } => Ok(None),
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

async fn wait_preparation(client: &Client, preparation: Preparation) -> Result<Preparation> {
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
                eprintln!("image preparation {id}: {progress}");
                previous = progress.to_owned();
            }

            match &preparation.state {
                PreparationState::Ready { .. } if preparation.availability == Availability::Evicted => {
                    Err(Error::conflict(
                        "this import completed but its cache was evicted; use a new request ID to prepare it again",
                    ))
                }
                PreparationState::Ready { .. } => Ok(Some(preparation)),
                PreparationState::Failed { reason, category } => Err(Error::new(
                    Category::from_failure(*category),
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
