use std::{fs::File, mem, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::{millis, units::MIB_PER_GIB};
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, RegistryReference, RequestId, Resources, Runtime,
    api::route,
    bundle::Mount,
    image::{BUILD_IMAGE, BuildImageRequest, Preparation},
};
use clap::Args;

use crate::{
    cli::parse,
    egress,
    image::{self, PREPARATION_TIMEOUT},
    instance::{create, exec, files::Files},
    output::Output,
    runtime,
};

const CONTEXT: &str = "/context";

const OUTPUT: &str = "/out/image.tar";

// The sandbox stops after this long, so a build whose client went away
// doesn't hold its room.
const BUILD_TIMEOUT: Duration = Duration::from_hours(1);

const DOCKERFILE: &str = "Dockerfile";

const DEFAULT_CPUS: u8 = 2;

const DEFAULT_MEMORY_MIB: u32 = 4096;

const DEFAULT_WRITABLE_MIB: u32 = 20 * MIB_PER_GIB;

#[derive(Args)]
pub(crate) struct BuildArgs {
    #[arg(help = "The build context, a directory that goes to the sandbox as a bundle")]
    directory: PathBuf,

    #[arg(
        short = 't',
        long = "tag",
        help = "The name to import the built image under"
    )]
    name: String,

    #[arg(
        short = 'f',
        long = "file",
        default_value = DOCKERFILE,
        help = "The Dockerfile, relative to the context"
    )]
    dockerfile: String,

    #[arg(long, help = "The Dockerfile stage to build")]
    target: Option<String>,

    #[arg(
        long = "build-arg",
        value_name = "NAME=VALUE",
        help = "A build argument of the Dockerfile; repeat for several"
    )]
    build_args: Vec<String>,

    #[arg(long, help = "Also push the built image to this registry reference")]
    push: Option<RegistryReference>,

    #[arg(
        long,
        help = "Where the build may connect, for base images and packages; `none` by default"
    )]
    egress: Option<EgressPolicy>,

    #[arg(
        long,
        conflicts_with = "egress",
        help = "The egress policy of the build, by name or ID:REVISION"
    )]
    egress_policy: Option<String>,

    #[arg(
        long,
        help = "The runtime to build in and for; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(long, default_value_t = DEFAULT_CPUS, help = "The virtual CPUs of the build")]
    cpus: u8,

    #[arg(long, default_value_t = DEFAULT_MEMORY_MIB, help = "The memory of the build")]
    memory_mib: u32,

    #[arg(long, default_value_t = DEFAULT_WRITABLE_MIB, help = "The sandbox's writable disk")]
    writable_mib: u32,
}

impl BuildArgs {
    // A build of a Dockerfile that comes with Capsid.
    pub(crate) fn new(
        directory: PathBuf,
        name: String,
        egress: Option<EgressPolicy>,
        egress_policy: Option<String>,
        runtime: Option<Runtime>,
    ) -> Self {
        Self {
            directory,
            name,
            dockerfile: DOCKERFILE.to_owned(),
            target: None,
            build_args: Vec::new(),
            push: None,
            egress,
            egress_policy,
            runtime,
            cpus: DEFAULT_CPUS,
            memory_mib: DEFAULT_MEMORY_MIB,
            writable_mib: DEFAULT_WRITABLE_MIB,
        }
    }
}

// Builds in a sandbox of the project: the context as a bundle, BuildKit from
// the daemon's guest assets, the output streamed here, and the result copied
// out and imported. The sandbox goes whether the build passed or not.
pub(crate) async fn run(mut args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let build_args = parse::variables("--build-arg", mem::take(&mut args.build_args))?;
    let egress = match &args.egress_policy {
        Some(selector) => egress::selection(client, selector).await?,
        None => args.egress.unwrap_or_default(),
    };
    let runtime = runtime::choose(client, args.runtime, false).await?;
    let context = client.import_bundle(&args.directory).await?;
    output.progress(format_args!("build context bundle {}", context.id));
    let preparation: Preparation = client
        .post(
            route::BUILD_IMAGES,
            &BuildImageRequest {
                request_id: RequestId::new(),
                runtime,
            },
        )
        .await?;
    image::wait_preparation(client, preparation, PREPARATION_TIMEOUT, output).await?;

    let mut launch = Launch::new(BUILD_IMAGE.to_owned());
    launch.bundles = vec![Mount {
        bundle: context.id,
        target: CONTEXT.to_owned(),
    }];
    launch.egress = egress;
    launch.lifetime_ms = Some(millis(BUILD_TIMEOUT));
    launch.runtime = runtime;
    launch.containers = true;
    launch.resources = Resources {
        vcpus: args.cpus,
        memory_mib: args.memory_mib,
        writable_mib: args.writable_mib,
        ..Resources::default()
    };
    // The image's entrypoint is the BuildKit daemon.
    let run = create::throwaway("build", launch)?;
    create::with_sandbox(client, run, output, async |sandbox| {
        build(client, sandbox, &args, build_args, output).await
    })
    .await
}

async fn build(
    client: &Client,
    sandbox: &Instance,
    args: &BuildArgs,
    build_args: impl IntoIterator<Item = (String, String)>,
    output: Output,
) -> Result<ExitCode> {
    let mut argv: Vec<String> = ["capsid-build", "--frontend", "dockerfile.v0"]
        .map(str::to_owned)
        .into();
    for name in ["context", "dockerfile"] {
        argv.extend(["--local".to_owned(), format!("{name}={CONTEXT}")]);
    }

    let mut option = |value: String| argv.extend(["--opt".to_owned(), value]);
    option(format!("filename={}", args.dockerfile));
    if let Some(target) = &args.target {
        option(format!("target={target}"));
    }

    for (name, value) in build_args {
        option(format!("build-arg:{name}={value}"));
    }

    argv.extend(["--output".to_owned(), format!("type=oci,dest={OUTPUT}")]);
    if !exec::streamed(client, sandbox, argv, None)
        .await?
        .succeeded()
    {
        return Err(Error::invalid(
            "the build failed; BuildKit's output is above",
        ));
    }

    let staging = tempfile::tempdir()?;
    let archive = staging.path().join("image.tar");
    Files::of(client, sandbox)?
        .copy_to(OUTPUT, 0, None, &mut File::create(&archive)?)
        .await?;
    image::import(
        client,
        image::Import {
            request_id: RequestId::new(),
            archive,
            name: args.name.clone(),
            reference: None,
            runtime: sandbox.spec.runtime,
            timeout: PREPARATION_TIMEOUT,
        },
        output,
    )
    .await?;
    if let Some(reference) = &args.push {
        image::push(client, args.name.clone(), reference.clone(), output).await?;
    }
    Ok(ExitCode::SUCCESS)
}
