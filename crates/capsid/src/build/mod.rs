mod files;
mod follow;

use std::{
    collections::BTreeMap,
    io::Write as _,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    Name, RegistryReference, Resources, Runtime,
    api::route,
    image::{
        build::{
            Build, BuildRequest, DEFAULT_MEMORY_MIB, DEFAULT_VCPUS, DEFAULT_WRITABLE_MIB, Spec,
            State,
        },
        version::{PushReceipt, Tagged, validate_name},
    },
};
use capsid_protocol::secrets::SecretBinding;
use clap::Args;
use serde::Serialize;
use tokio::signal::unix::{Signal, SignalKind, signal};

pub(crate) use self::files::Files;
use crate::{
    cli::{RequestArgs, parse},
    egress::EgressArgs,
    exit::{self, INTERRUPTED},
    image,
    output::Output,
    runtime,
};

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
#[command(mut_arg("egress", |arg| arg.help(
    "Where the build may connect: `public`, which is the default, or `none`"
)))]
pub(crate) struct Options {
    #[arg(
        long,
        conflicts_with = "detach",
        help = "Also push the image to this registry reference, with the project's login for that registry"
    )]
    push: Option<RegistryReference>,

    #[arg(
        short = 'd',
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
    egress: EgressArgs,

    #[arg(
        long,
        help = "The runtime to build in; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(long, default_value_t = DEFAULT_VCPUS, help = "The virtual CPUs of the build")]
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

#[derive(Serialize)]
struct Built {
    #[serde(flatten)]
    image: Tagged,

    #[serde(skip_serializing_if = "Option::is_none")]
    pushed: Option<PushReceipt>,
}

pub(crate) async fn run(args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let files = Files::find(&args.directory, args.dockerfile.as_deref(), args.with_git)?;
    build(client, args.name, files, args.recipe, args.options, output).await
}

// Builds the Dockerfile in a directory that comes with Capsid.
pub(crate) async fn build_own(
    client: &Client,
    name: String,
    directory: &Path,
    options: Options,
    output: Output,
) -> Result<ExitCode> {
    let files = Files::find(directory, None, false)?;
    build(client, name, files, RecipeArgs::default(), options, output).await
}

// Builds `image` as `spec`, the `build` of a manifest, says, and returns the
// version that came out. An interrupt ends the command.
pub(crate) async fn build_manifest(
    client: &Client,
    image: &str,
    spec: Spec,
    output: Output,
) -> Result<String> {
    let dockerfile = spec.dockerfile.map(|path| spec.context.join(path));
    let files = Files::find(&spec.context, dockerfile.as_deref(), false)?;
    let request = BuildRequest {
        target: spec.target,
        arguments: spec.args,
        secrets: spec.secrets,
        ssh: spec.ssh,
        cache: spec.cache,
        egress: spec.egress,
        ..BuildRequest::new(
            image.to_owned(),
            runtime::choose(client, None, false).await?,
        )
    };
    let mut interrupts = signal(SignalKind::interrupt())?;
    let built = match start(client, files, request, &mut interrupts, output).await? {
        Some(build) => finish(client, build, &mut interrupts, output).await?,
        None => None,
    };
    let Some(built) = built else {
        exit::interrupted();
    };
    exit::on_interrupt(interrupts);
    output.progress(format_args!("built {built}"));
    Ok(built.to_string())
}

// What a plan has in place of `image`, which a deploy would build first: its
// current version, if it has one.
pub(crate) async fn image_to_plan(client: &Client, image: &str, output: Output) -> Result<String> {
    let found = image::find(client, image).await?;
    let Some(name) = found.and_then(|found| found.name) else {
        output.progress(format_args!(
            "a deploy builds {image}, which has no version yet"
        ));
        return Ok(image.to_owned());
    };

    let current = name.tagged().to_string();
    output.progress(format_args!(
        "a deploy builds {image} first; this is the plan for {current}"
    ));
    Ok(current)
}

async fn build(
    client: &Client,
    name: String,
    files: Files,
    recipe: RecipeArgs,
    options: Options,
    output: Output,
) -> Result<ExitCode> {
    let request = BuildRequest {
        request_id: options.request.announce("build", output),
        target: recipe.target,
        arguments: parse::variables("--build-arg", recipe.arguments)?,
        secrets: parse_secrets(recipe.secrets)?,
        ssh: recipe.ssh,
        cache: options.cache,
        cache_size_mib: options.cache_mib,
        no_cache: options.no_cache,
        pull: options.pull,
        egress: options
            .egress
            .or_public()
            .choice(client)
            .await?
            .unwrap_or_default(),
        resources: Resources {
            vcpus: options.cpus,
            memory_mib: options.memory_mib,
            writable_mib: options.writable_mib,
            ..Resources::default()
        },
        timeout_ms: options.timeout.map(millis),
        ..BuildRequest::new(name, runtime::choose(client, options.runtime, false).await?)
    };
    let mut interrupts = signal(SignalKind::interrupt())?;
    let Some(build) = start(client, files, request, &mut interrupts, output).await? else {
        return Ok(ExitCode::from(INTERRUPTED));
    };
    if options.detach {
        output.line(&build, build.id())?;
        return Ok(ExitCode::SUCCESS);
    }

    let Some(image) = finish(client, build, &mut interrupts, output).await? else {
        return Ok(ExitCode::from(INTERRUPTED));
    };
    exit::on_interrupt(interrupts);
    let pushed = match options.push {
        Some(reference) => {
            output.progress(format_args!("built {image}; pushing it to {reference}"));
            Some(image::push(client, image.to_string(), reference).await?)
        }
        None => None,
    };
    let built = Built { image, pushed };
    output.show(&built, |out| {
        writeln!(out, "{}", built.image)?;
        match &built.pushed {
            Some(receipt) => writeln!(out, "{receipt}"),
            None => Ok(()),
        }
    })?;
    Ok(ExitCode::SUCCESS)
}

// Sends the files and has the leader build them, unless an interrupt comes first.
async fn start(
    client: &Client,
    files: Files,
    mut request: BuildRequest,
    interrupts: &mut Signal,
    output: Output,
) -> Result<Option<Build>> {
    validate_name(&request.name)?;
    tokio::select! {
        sent = files.send(client, &mut request, output) => sent?,
        _ = interrupts.recv() => return Ok(None),
    }
    Ok(Some(client.post(route::IMAGE_BUILDS, &request).await?))
}

// Shows a build's output, on standard error, until it ends. An interrupt cancels
// the build.
async fn finish(
    client: &Client,
    build: Build,
    interrupts: &mut Signal,
    output: Output,
) -> Result<Option<Tagged>> {
    let id = build.id();
    let ended = tokio::select! {
        biased;
        _ = interrupts.recv() => {
            let build: Build = client.post(&route::image_build_cancel(id), &()).await?;
            match build.state {
                State::Built { image } => {
                    output.progress(format_args!("built {image} before the interrupt"));
                }
                _ => output.progress("the build was cancelled"),
            }
            return Ok(None);
        }
        ended = follow::to_end(client, build, output) => ended?,
    };
    match ended.state {
        State::Built { image } => Ok(Some(image)),
        State::Failed {
            category, reason, ..
        } => Err(Error::failure(category, reason)),
        state => Err(Error::conflict(format!("the build was {}", state.kind()))),
    }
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
