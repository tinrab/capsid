mod files;
mod follow;

use std::{collections::BTreeMap, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{millis, units::MIB_PER_GIB};
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RegistryReference, Resources, Runtime,
    api::route,
    image::build::{Build, BuildRequest, State},
};
use capsid_protocol::secrets::SecretBinding;
use clap::Args;
use tokio::signal::unix::{SignalKind, signal};

use self::files::Files;
use crate::{
    cli::{RequestArgs, parse},
    egress::EgressArgs,
    exit::INTERRUPTED,
    image,
    output::Output,
    runtime,
};

const DEFAULT_CPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 4096;

const DEFAULT_WRITABLE_MIB: u32 = 20 * MIB_PER_GIB;

#[derive(Args)]
pub(crate) struct BuildArgs {
    #[arg(
        help = "The build context, a directory, of which the build gets what .dockerignore leaves; `-` builds a Dockerfile from standard input without one"
    )]
    directory: PathBuf,

    #[arg(
        short = 't',
        long = "tag",
        help = "The name that gets the image as its next version"
    )]
    name: String,

    #[arg(
        short = 'f',
        long = "file",
        help = "The Dockerfile, or `-` for standard input; the context's own by default"
    )]
    dockerfile: Option<PathBuf>,

    #[arg(long, help = "Send the context's .git too")]
    with_git: bool,

    #[command(flatten)]
    recipe: RecipeArgs,

    #[command(flatten)]
    options: Options,
}

// What a build passes to its Dockerfile.
#[derive(Default, Args)]
struct RecipeArgs {
    #[arg(long, help = "The Dockerfile stage to build")]
    target: Option<String>,

    #[arg(
        long = "build-arg",
        value_name = "NAME=VALUE",
        help = "A build argument of the Dockerfile; repeat for several"
    )]
    arguments: Vec<String>,

    #[arg(
        long = "secret",
        value_name = "ID[=SECRET[@REVISION]]",
        help = "A secret of the project that `RUN --mount=type=secret,id=ID` reads, by the same name unless you give another; repeat for several"
    )]
    secrets: Vec<String>,

    #[arg(
        long,
        value_name = "SECRET[@REVISION]",
        help = "The secret with the private key that `RUN --mount=type=ssh` signs with"
    )]
    ssh: Option<SecretBinding>,
}

// How a build runs, whatever it builds.
#[derive(Args)]
pub(crate) struct Options {
    #[arg(
        long,
        conflicts_with = "detach",
        help = "Also push the image to this registry reference, with the project's login for that registry"
    )]
    push: Option<RegistryReference>,

    #[arg(
        long,
        help = "Print the build's ID and leave it running; `capsid image builds` lists it"
    )]
    detach: bool,

    #[arg(
        long,
        value_name = "NAME",
        help = "Keep the steps in a cache of this name; by default the project's builds share one, and in gVisor those of one image; builds with the same cache take turns"
    )]
    cache: Option<Name>,

    #[arg(
        long,
        help = "The size of the cache of Firecracker builds, 20480 by default; a cache of another size starts over"
    )]
    cache_mib: Option<u64>,

    #[arg(long, help = "Run every step again")]
    no_cache: bool,

    #[arg(long, help = "Look up again where the tags of the base images lead")]
    pull: bool,

    #[command(flatten)]
    pub(crate) egress: EgressArgs,

    #[arg(
        long,
        help = "The runtime to build in; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(long, default_value_t = DEFAULT_CPUS, help = "The virtual CPUs of the build")]
    cpus: u8,

    #[arg(long, default_value_t = DEFAULT_MEMORY_MIB, help = "The memory of the build")]
    memory_mib: u32,

    #[arg(long, default_value_t = DEFAULT_WRITABLE_MIB, help = "The sandbox's writable disk")]
    writable_mib: u32,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "Stop the build after this long, 1h by default"
    )]
    timeout: Option<Duration>,

    #[command(flatten)]
    request: RequestArgs,
}

pub(crate) async fn run(args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let files = Files::find(&args.directory, args.dockerfile.as_deref(), args.with_git)?;
    build(client, args.name, files, args.recipe, args.options, output).await
}

// Builds the Dockerfile in a directory that comes with Capsid.
pub(crate) async fn build_own(
    client: &Client,
    name: String,
    directory: PathBuf,
    options: Options,
    output: Output,
) -> Result<ExitCode> {
    let files = Files::find(&directory, None, false)?;
    build(client, name, files, RecipeArgs::default(), options, output).await
}

// Sends the files, has the leader run the build, and shows its output, on
// standard error, until it ends. An interrupt ends the build too.
async fn build(
    client: &Client,
    name: String,
    files: Files,
    recipe: RecipeArgs,
    options: Options,
    output: Output,
) -> Result<ExitCode> {
    let request_id = options.request.announce("build", output);
    let arguments = parse::variables("--build-arg", recipe.arguments)?;
    let secrets = parse_secrets(recipe.secrets)?;
    let egress = options.egress.choice(client).await?.unwrap_or_default();
    let runtime = runtime::choose(client, options.runtime, false).await?;
    let mut interrupts = signal(SignalKind::interrupt())?;
    let (context, dockerfile) = tokio::select! {
        sent = files.send(client, &name, output) => sent?,
        _ = interrupts.recv() => return Ok(ExitCode::from(INTERRUPTED)),
    };
    let request = BuildRequest {
        request_id,
        name,
        context,
        dockerfile,
        target: recipe.target,
        arguments,
        secrets,
        ssh: recipe.ssh,
        cache: options.cache,
        cache_size_mib: options.cache_mib,
        no_cache: options.no_cache,
        pull: options.pull,
        egress,
        runtime,
        resources: Resources {
            vcpus: options.cpus,
            memory_mib: options.memory_mib,
            writable_mib: options.writable_mib,
            ..Resources::default()
        },
        timeout_ms: options.timeout.map(millis),
    };
    let build: Build = client.post(route::IMAGE_BUILDS, &request).await?;
    if options.detach {
        output.line(&build, build.id())?;
        return Ok(ExitCode::SUCCESS);
    }

    let ended = tokio::select! {
        biased;
        _ = interrupts.recv() => {
            let _: Build = client
                .post(&route::image_build_cancel(request_id), &())
                .await?;
            return Ok(ExitCode::from(INTERRUPTED));
        }
        ended = follow::to_end(client, build, output) => ended?,
    };
    let image = match ended.state {
        State::Built { image } => image,
        State::Failed { category, reason } => return Err(Error::failure(category, reason)),
        state => return Err(Error::conflict(format!("the build was {}", state.kind()))),
    };
    output.line(&image, &image)?;
    if let Some(reference) = options.push {
        image::push(client, image.to_string(), reference, output).await?;
    }
    Ok(ExitCode::SUCCESS)
}

// `ID=SECRET`, or an ID that is the secret's name too.
fn parse_secrets(values: Vec<String>) -> Result<BTreeMap<String, SecretBinding>> {
    let values = values
        .into_iter()
        .map(|value| {
            if value.contains('=') {
                value
            } else {
                format!("{value}={value}")
            }
        })
        .collect();
    parse::pairs("--secret", "ID[=SECRET[@REVISION]]", values, |binding| {
        Ok(binding.parse()?)
    })
}
