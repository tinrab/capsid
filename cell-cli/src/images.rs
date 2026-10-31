//! CLI operations for images.
use super::{Commands, ImageCommands, output, print_json};
use cell::{
    client::Client,
    domain::{RequestId, RunState},
    preparation::{self, CatalogEntry, ImportRequest, Preparation, PreparationState},
    pruning::{PruneOperation, PruneRequest, PruneState},
    store::Creation,
};
use std::{
    io::{self, Write},
    process::ExitCode,
    time::{Duration, Instant},
};

pub(super) async fn run(command: Commands, client: Client) -> io::Result<ExitCode> {
    match command {
        Commands::Pull {
            image,
            runtime,
            request_id,
            json,
        } => {
            let request = cell::pull::PullRequest {
                request_id: request_id.unwrap_or_default(),
                reference: image,
                runtime,
            };
            eprintln!("pull request {}: {}", request.request_id, request.reference);
            let mut job: cell::pull::PullOperation =
                client.post("/v1/image-pulls", &request).await?;
            let deadline = Instant::now() + Duration::from_secs(420);
            let mut previous = String::new();
            loop {
                use cell::pull::PullState;
                let stage = match &job.state {
                    PullState::Queued {
                        reason: Some(reason),
                    } => &format!("queued: {reason}"),
                    PullState::Queued { reason: None } => "queued",
                    PullState::Resolving => "resolving",
                    PullState::Transferring => "transferring",
                    PullState::Preparing => "preparing",
                    PullState::Ready => "ready",
                    PullState::Failed { .. } => "failed",
                };
                if stage != previous {
                    eprintln!("pull {}: {stage}", request.request_id);
                    previous = stage.to_owned();
                }
                match &job.state {
                    PullState::Ready => {
                        let preparation: Preparation = client
                            .get(&format!(
                                "/v1/image-preparations/{}",
                                job.preparation.ok_or_else(|| io::Error::other(
                                    "completed pull is missing its preparation"
                                ))?
                            ))
                            .await?;
                        if preparation.availability == preparation::Availability::Evicted {
                            return Err(io::Error::other(
                                "this pull completed but its cache was evicted; use a new request ID to prepare it again",
                            ));
                        }
                        if json {
                            print_json(&job)?;
                        } else {
                            writeln!(output::stdout(), "{}", request.reference)?;
                        }
                        break;
                    }
                    PullState::Failed { reason, category } => {
                        return Err(io::Error::other(
                            category.diagnostic("image acquisition", reason),
                        ));
                    }
                    _ => {}
                }
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        format!(
                            "pull {} is still pending; retry with the same --request-id",
                            request.request_id
                        ),
                    ));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
                job = client
                    .get(&format!("/v1/image-pulls/{}", request.request_id))
                    .await?;
            }
        }
        Commands::Image { command } => match command {
            ImageCommands::Import {
                archive,
                name,
                reference,
                runtime,
                request_id,
            } => {
                let request_id = request_id.unwrap_or_default();
                eprintln!("image import request {request_id}: transferring OCI archive");
                let archive = client.upload_image(&archive).await?;
                let job: Preparation = client
                    .post(
                        "/v1/image-imports",
                        &ImportRequest {
                            request_id,
                            archive,
                            name: name.clone(),
                            reference,
                            runtime,
                        },
                    )
                    .await?;
                eprintln!("image preparation {} attempt {}", job.id, job.attempt);
                wait_preparation(&client, job).await?;
                writeln!(output::stdout(), "{name}")?;
            }
            ImageCommands::Ls { json } => {
                let images: Vec<CatalogEntry> = client.get("/v1/image-catalog").await?;
                if json {
                    print_json(&images)?;
                } else {
                    writeln!(output::stdout(), "NAME\tRUNTIME\tSTATE\tPREPARATION")?;
                    for entry in images {
                        writeln!(
                            output::stdout(),
                            "{}\t{}\t{}\t{}",
                            entry.name,
                            entry.preparation.request.runtime,
                            preparation_name(&entry.preparation.state),
                            entry.preparation.id
                        )?;
                    }
                }
            }
            ImageCommands::Inspect { name } => {
                let image: serde_json::Value = client.get(&image_path(&name)?).await?;
                print_json(&image)?;
            }
            ImageCommands::Usage { json } => {
                let usage: cell::storage::CacheUsage = client.get("/v1/cache").await?;
                if json {
                    print_json(&usage)?;
                } else {
                    writeln!(
                        output::stdout(),
                        "{} bytes stored, {} reserved, limit {}, {} leases",
                        usage.used_bytes,
                        usage.reserved_bytes,
                        usage.limit_bytes,
                        usage.leases
                    )?;
                }
            }
            ImageCommands::Prune {
                all,
                json,
                request_id,
            } => {
                let request = PruneRequest {
                    request_id: request_id.unwrap_or_default(),
                    all,
                };
                eprintln!("cache prune request {}", request.request_id);
                let mut operation: PruneOperation =
                    client.post("/v1/cache/prunes", &request).await?;
                let deadline = Instant::now() + Duration::from_secs(180);
                loop {
                    match &operation.state {
                        PruneState::Complete {
                            images,
                            artifacts,
                            reclaimed_bytes,
                        } => {
                            if json {
                                print_json(&operation)?;
                            } else {
                                writeln!(
                                    output::stdout(),
                                    "removed {images} images and {artifacts} artifacts; reclaimed {reclaimed_bytes} bytes"
                                )?;
                            }
                            break;
                        }
                        PruneState::Failed { reason } => {
                            return Err(io::Error::other(reason.clone()));
                        }
                        PruneState::Running { .. } => {}
                    }
                    if Instant::now() >= deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            format!(
                                "cache prune {} is still pending; retry with the same --request-id",
                                request.request_id
                            ),
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    operation = client
                        .get(&format!("/v1/cache/prunes/{}", request.request_id))
                        .await?;
                }
            }
        },
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid command group",
            ));
        }
    }
    Ok(ExitCode::SUCCESS)
}

pub(super) fn image_path(name: &str) -> io::Result<String> {
    if cell::image::validate_alias(name).is_ok() {
        return Ok(format!("/v1/image-catalog/{name}"));
    }
    let reference = name
        .parse::<cell_registry::RegistryReference>()
        .map_err(io::Error::other)?;
    Ok(format!("/v1/image-catalog/{reference}"))
}

pub(super) fn preparation_name(state: &PreparationState) -> &'static str {
    match state {
        PreparationState::Queued => "queued",
        PreparationState::Preparing { .. } => "preparing",
        PreparationState::Ready { .. } => "ready",
        PreparationState::Failed { .. } => "failed",
        PreparationState::Unknown { .. } => "unknown",
    }
}

pub(super) async fn wait_preparation(client: &Client, mut job: Preparation) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(240);
    let mut previous = String::new();
    loop {
        let progress = match &job.state {
            PreparationState::Preparing { stage } => stage.as_str(),
            state => preparation_name(state),
        };
        if progress != previous {
            eprintln!("image preparation {}: {progress}", job.id);
            previous = progress.to_owned();
        }
        match job.state {
            PreparationState::Ready { .. } => {
                if job.availability == preparation::Availability::Evicted {
                    return Err(io::Error::other(
                        "this import completed but its cache was evicted; use a new request ID to prepare it again",
                    ));
                }
                return Ok(());
            }
            PreparationState::Failed { reason, category } => {
                return Err(io::Error::other(
                    category.diagnostic("image preparation", &reason),
                ));
            }
            PreparationState::Unknown { reason } => {
                return Err(io::Error::other(reason));
            }
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!(
                    "preparation {} is still pending; inspect the image before retrying",
                    job.id
                ),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        job = client
            .get(&format!("/v1/image-preparations/{}", job.id))
            .await?;
    }
}

pub(super) async fn wait_run(
    client: &Client,
    request: RequestId,
    mut response: cell::runs::RunResponse,
) -> io::Result<Creation> {
    let deadline = Instant::now() + Duration::from_secs(420);
    let mut previous = None;
    loop {
        match response {
            cell::runs::RunResponse::Created(creation) => return Ok(*creation),
            cell::runs::RunResponse::Pending(intent) => match intent.state {
                RunState::Pending { stage } => {
                    if previous != Some(stage) {
                        if stage == cell::domain::RunStage::Capacity
                            && let Some(worker) = intent.worker
                        {
                            eprintln!(
                                "run request {request}: waiting for capacity on worker {worker}"
                            );
                        } else {
                            eprintln!(
                                "run request {request}: {}",
                                match stage {
                                    cell::domain::RunStage::Capacity =>
                                        "waiting for local capacity",
                                    cell::domain::RunStage::Queued => "queued",
                                    cell::domain::RunStage::Resolving => "resolving",
                                    cell::domain::RunStage::Transferring => "transferring",
                                    cell::domain::RunStage::Preparing => "preparing",
                                }
                            );
                        }
                        previous = Some(stage);
                    }
                }
                RunState::Failed { reason } => return Err(io::Error::other(reason)),
                RunState::Cancelled => {
                    return Err(io::Error::other(
                        "run request was cancelled; use a new request ID for a new launch",
                    ));
                }
                RunState::Created { .. } => {
                    return Err(io::Error::other(
                        "run request committed without its creation result",
                    ));
                }
            },
        }
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("run request {request} is still pending; retry with the same --request-id"),
            ));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        response = client.get(&format!("/v1/runs/{request}")).await?;
    }
}
