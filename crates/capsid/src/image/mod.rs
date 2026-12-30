pub(crate) mod builds;
pub(crate) mod steps;

use std::{io::Write, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{Category, millis, units::MIB};
use capsid_error::{Error, Result};
use capsid_model::{
    RegistryReference, RequestId, Selector,
    api::{CacheUsage, CommitRequest, route},
    image::{
        request::{ImageOperation, ImageRequest, Source, State},
        version::{
            ImageHistory, ImageInspection, ImageList, NamedImage, PruneRequest, PushReceipt,
            PushRequest, RemoveRequest, RemovedImages, RollbackRequest, ShareRequest, TagRequest,
            Tagged, Version,
        },
    },
    project::Share,
};
use capsid_protocol::ContentDigest;
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, TimeoutArgs, parse},
    output::{Output, Table, or_dash},
    wait,
};

// The daemon itself ends a pull that is too slow for its size.
const REQUEST_TIMEOUT: Duration = Duration::from_hours(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "The project's images, which are names with numbered versions"
    )]
    Image(ImageCommand),

    #[command(
        about = "Pull an image from a registry, which adds a version if the reference leads to another image than before"
    )]
    Pull(PullArgs),

    #[command(
        about = "Save a running Firecracker or gVisor sandbox's changes as a version of an image, with its command, working directory, and user; the environment stays the base image's"
    )]
    Commit(CommitArgs),
}

#[derive(Args)]
pub(crate) struct CommitArgs {
    sandbox: Selector,

    name: String,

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

    #[command(flatten)]
    timeout: TimeoutArgs,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Subcommand)]
pub(crate) enum ImageCommand {
    #[command(about = "Import an OCI layout, a directory or a tar, as a version of a name")]
    Import(ImportArgs),

    #[command(about = "List the images with their current versions, and what is being pulled")]
    Ls,

    #[command(about = "List the versions of an image, from the newest")]
    History { name: String },

    #[command(about = "Show an image, such as `app`, `app@3`, or `sha256:…`")]
    Inspect { image: String },

    #[command(about = "Give an image another name, which keeps it for as long as that name does")]
    Tag {
        #[arg(help = "The image, such as app or app@3")]
        image: String,

        #[arg(help = "The name that gets a version of it")]
        name: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Move a name back to the version before its current one, or to the one you name; no version is removed"
    )]
    Rollback {
        #[arg(help = "The name, or one of its versions, such as app@3")]
        image: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Remove a name with all of its versions, or one version, such as app@3, unless something uses it"
    )]
    Rm { image: String },

    #[command(
        about = "Write an image to a new file, as an OCI layout tar that `image import` and `docker load` read"
    )]
    Export { image: String, file: PathBuf },

    #[command(
        about = "Push an image to a registry tag, with the project's login for that registry"
    )]
    Push {
        image: String,

        reference: RegistryReference,
    },

    #[command(
        about = "Share a name of the selected project with the projects below it, or with every project, which takes a cluster admin; `private` stops sharing"
    )]
    Share {
        name: String,

        #[arg(long, default_value = "subtree", help = "Who may use the name")]
        with: Share,
    },

    #[command(
        about = "Run the steps of a file that the project doesn't have yet, each on the image of the one before, and print the digest of the last one's image"
    )]
    BuildSteps(steps::BuildStepsArgs),

    #[command(
        about = "List the builds of Dockerfiles: those that run, and those that ended within a day"
    )]
    Builds,

    #[command(about = "Stop a build of a Dockerfile")]
    CancelBuild {
        #[arg(help = "The build's ID, which `capsid build` prints")]
        id: RequestId,
    },

    #[command(about = "Show what images take on the daemon's host")]
    Usage,

    #[command(
        about = "Remove the project's names that nothing uses, with all of their versions, and the steps of its builds"
    )]
    Prune {
        #[arg(
            long,
            value_name = "TIME",
            value_parser = parse::duration,
            help = "Spare the names and steps that something used, and the names that got a version, within this time, such as 30d"
        )]
        unused_for: Option<Duration>,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Pull(args) => {
            let request_id = args.request.announce("pull", output);
            let timeout = args.timeout.or(REQUEST_TIMEOUT);
            let pulled = pull(client, args.image, request_id, timeout, output).await?;
            output.line(&pulled, &pulled)?;
        }
        Command::Commit(args) => {
            let request = CommitRequest {
                request_id: args.request.announce("commit", output),
                name: args.name,
                base_process: args.base_process,
            };
            let timeout = args.timeout.or(REQUEST_TIMEOUT);
            let committed = commit(client, &args.sandbox, &request, timeout, output).await?;
            output.line(&committed, &committed)?;
        }
        Command::Image(ImageCommand::Import(args)) => {
            let import = Import {
                request_id: args.request.announce("image import", output),
                archive: args.archive,
                name: args.name,
                reference: args.reference,
                timeout: args.timeout.or(REQUEST_TIMEOUT),
            };
            let imported = self::import(client, import, output).await?;
            output.line(&imported, &imported)?;
        }
        Command::Image(ImageCommand::Ls) => list(client, output).await?,
        Command::Image(ImageCommand::History { name }) => history(client, &name, output).await?,
        Command::Image(ImageCommand::Inspect { image }) => {
            let image: ImageInspection = client.get(&route::image(&image)).await?;
            output.describe(&image)?;
        }
        Command::Image(ImageCommand::Tag {
            image,
            name,
            request,
        }) => {
            let request = TagRequest {
                request_id: request.announce("image tag", output),
                image,
                name,
            };
            let tagged: Tagged = client.post(route::IMAGE_TAGS, &request).await?;
            output.line(&tagged, &tagged)?;
        }
        Command::Image(ImageCommand::Rollback { image, request }) => {
            let request = RollbackRequest {
                request_id: request.announce("image rollback", output),
                image,
            };
            let current: Tagged = client.post(route::IMAGE_ROLLBACKS, &request).await?;
            output.line(&current, &current)?;
        }
        Command::Image(ImageCommand::Rm { image }) => {
            let removed = client
                .post(route::IMAGE_REMOVALS, &RemoveRequest { image })
                .await?;
            show_removed(&removed, output)?;
        }
        Command::Image(ImageCommand::Export { image, file }) => {
            let digest = client.export_image(&image, &file).await?;
            output.line(&digest, &digest)?;
        }
        Command::Image(ImageCommand::Push { image, reference }) => {
            push(client, image, reference, output).await?;
        }
        Command::Image(ImageCommand::Share { name, with }) => {
            let image = share(client, name, with).await?;
            output.line(&image, &image.name)?;
        }
        Command::Image(ImageCommand::BuildSteps(args)) => {
            steps::build_steps(client, args, output).await?;
        }
        Command::Image(ImageCommand::Builds) => builds::list(client, output).await?,
        Command::Image(ImageCommand::CancelBuild { id }) => {
            builds::cancel(client, id, output).await?;
        }
        Command::Image(ImageCommand::Usage) => usage(client, output).await?,
        Command::Image(ImageCommand::Prune { unused_for }) => {
            let request = PruneRequest {
                unused_for_ms: unused_for.map_or(0, millis),
            };
            let removed = client.post(route::IMAGE_PRUNES, &request).await?;
            show_removed(&removed, output)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

// The image that the project sees under a name, a version, or a digest.
pub(crate) async fn find(client: &Client, image: &str) -> Result<Option<ImageInspection>> {
    match client.get(&route::image(image)).await {
        Ok(found) => Ok(Some(found)),
        Err(error) if error.category() == Category::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

async fn commit(
    client: &Client,
    sandbox: &Selector,
    request: &CommitRequest,
    timeout: Duration,
    output: Output,
) -> Result<Tagged> {
    let path = route::instance_commit(sandbox);
    let ask = async || Ok(client.post(&path, request).await?);
    finish(client, request.request_id, ask, timeout, output).await
}

pub(crate) async fn share(client: &Client, name: String, share: Share) -> Result<NamedImage> {
    Ok(client
        .post(route::IMAGE_SHARES, &ShareRequest { name, share })
        .await?)
}

// The reference that somebody pulled the image by, unless `image` is a name of
// the project's own.
pub(crate) fn pulled_by(found: &ImageInspection, image: &str) -> Option<RegistryReference> {
    let reference = image.parse::<RegistryReference>().ok()?;
    let name = found.name.as_ref()?;
    (name.name == reference.to_string()).then_some(reference)
}

// The image that a name or a reference leads to now. It's pulled if the project
// lacks it, and so is a tag, which may have moved since the last pull.
pub(crate) async fn latest(client: &Client, image: &str, output: Output) -> Result<ContentDigest> {
    let reference = match find(client, image).await? {
        Some(found) => match pulled_by(&found, image) {
            Some(reference) if reference.digest().is_none() => reference,
            _ => return Ok(found.image.manifest.digest),
        },
        None => image.parse().map_err(|error| {
            Error::not_found(format!(
                "the project has no image {image}, and it is no registry reference"
            ))
            .with_source(error)
        })?,
    };
    let pulled = pull(client, reference, RequestId::new(), REQUEST_TIMEOUT, output).await?;
    Ok(pulled.image)
}

pub(crate) async fn pull(
    client: &Client,
    reference: RegistryReference,
    request_id: RequestId,
    timeout: Duration,
    output: Output,
) -> Result<Tagged> {
    let request = ImageRequest {
        request_id,
        source: Source::Registry { reference },
    };
    request_image(client, &request, timeout, output).await
}

pub(crate) struct Import {
    pub(crate) request_id: RequestId,

    pub(crate) archive: PathBuf,

    pub(crate) name: String,

    pub(crate) reference: Option<String>,

    pub(crate) timeout: Duration,
}

impl Import {
    pub(crate) fn new(archive: PathBuf, name: String) -> Self {
        Self {
            request_id: RequestId::new(),
            archive,
            name,
            reference: None,
            timeout: REQUEST_TIMEOUT,
        }
    }
}

// Uploads an OCI archive or layout, and waits until its image is stored.
pub(crate) async fn import(client: &Client, import: Import, output: Output) -> Result<Tagged> {
    let archive = client.upload_image(&import.archive).await?;
    let request = ImageRequest {
        request_id: import.request_id,
        source: Source::Archive {
            archive,
            name: import.name,
            reference: import.reference,
        },
    };
    request_image(client, &request, import.timeout, output).await
}

async fn request_image(
    client: &Client,
    request: &ImageRequest,
    timeout: Duration,
    output: Output,
) -> Result<Tagged> {
    let ask = async || Ok(client.post(route::IMAGE_REQUESTS, request).await?);
    finish(client, request.request_id, ask, timeout, output).await
}

// Asks for a version of an image, and waits until it's made. A new leader
// doesn't know the requests of the one before, so it's asked again.
async fn finish(
    client: &Client,
    id: RequestId,
    ask: impl AsyncFn() -> Result<ImageOperation>,
    timeout: Duration,
    output: Output,
) -> Result<Tagged> {
    let path = route::image_request(id);
    let mut first = Some(ask().await?);
    let mut previous = String::new();
    wait::until(
        timeout,
        async || {
            let operation = match first.take() {
                Some(operation) => operation,
                None => match client.get(&path).await {
                    Err(error) if error.category() == Category::NotFound => ask().await?,
                    found => found?,
                },
            };
            let stage = stage(&operation.state);
            if stage != previous {
                output.progress(format_args!("{}: {stage}", operation.name));
                previous = stage;
            }

            match operation.state {
                State::Ready { image } => Ok(Some(image)),
                State::Failed { category, reason } => Err(Error::failure(category, reason)),
                _ => Ok(None),
            }
        },
        || format!("image request {id} is still pending; retry with the same --request-id"),
    )
    .await
}

pub(crate) fn stage(state: &State) -> String {
    match state {
        State::Queued {
            reason: Some(reason),
        } => format!("queued: {reason}"),
        state => state.kind().to_string(),
    }
}

pub(crate) async fn push(
    client: &Client,
    image: String,
    reference: RegistryReference,
    output: Output,
) -> Result<()> {
    let receipt: PushReceipt = client
        .post(route::IMAGE_PUSHES, &PushRequest { image, reference })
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

fn show_removed(removed: &RemovedImages, output: Output) -> Result<()> {
    output.show(removed, |out| {
        removed
            .versions
            .iter()
            .try_for_each(|version| writeln!(out, "{version}"))?;
        match removed.steps {
            0 => Ok(()),
            steps => writeln!(out, "{steps} steps"),
        }
    })?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let list: ImageList = client.get(route::IMAGES).await?;
    let mut table = Table::listing(client, "NAME\tVERSION\tMIB\tFROM\tSHARED\tCREATED").await?;
    for NamedImage {
        project,
        name,
        share,
        current,
        ..
    } in &list.images
    {
        table.project_row(
            *project,
            format_args!(
                "{name}\t{}\t{}\t{}\t{share}\t{}",
                current.number,
                current.bytes.div_ceil(MIB),
                current.origin,
                current.created_at.timestamp(),
            ),
        );
    }

    for request in &list.requests {
        table.project_row(
            request.project,
            format_args!("{}\t-\t-\t{}\t-\t-", request.name, stage(&request.state)),
        );
    }

    output.table(&list, table)?;
    Ok(())
}

async fn history(client: &Client, name: &str, output: Output) -> Result<()> {
    let history: ImageHistory = client.get(&route::image_history(name)).await?;
    let mut table = Table::new("VERSION\tCURRENT\tMIB\tFROM\tBY\tCREATED\tIMAGE");
    for version in &history.versions {
        let Version {
            number,
            image,
            bytes,
            origin,
            created_at,
            created_by,
        } = version;
        let current = if *number == history.name.current.number {
            "yes"
        } else {
            "-"
        };
        table.row(format_args!(
            "{number}\t{current}\t{}\t{origin}\t{}\t{}\t{image}",
            bytes.div_ceil(MIB),
            or_dash(created_by.as_ref()),
            created_at.timestamp(),
        ));
    }

    output.table(&history, table)?;
    Ok(())
}

async fn usage(client: &Client, output: Output) -> Result<()> {
    let usage: CacheUsage = client.get(route::CACHE).await?;
    output.show(&usage, |out| {
        writeln!(
            out,
            "controller: {} MiB of layers",
            usage.blob_bytes.div_ceil(MIB)
        )?;
        let Some(worker) = &usage.worker else {
            return Ok(());
        };
        writeln!(
            out,
            "worker: {} images in {} MiB of at most {} MiB",
            worker.images,
            worker.used_bytes.div_ceil(MIB),
            worker.limit_bytes / MIB
        )?;
        writeln!(
            out,
            "worker: {} boot snapshots in {} MiB",
            worker.snapshots,
            worker.snapshot_bytes.div_ceil(MIB)
        )
    })?;
    Ok(())
}
