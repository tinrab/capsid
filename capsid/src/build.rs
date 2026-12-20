use std::{mem, path::PathBuf, process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    EgressPolicy, Instance, Launch, RegistryReference, RequestId, Resources, RunSpec, Runtime,
    Standby,
    api::route,
    bundle::Mount,
    image::{BUILD_IMAGE, BuildImageRequest, Preparation},
};
use clap::Args;

use crate::{
    cli::parse,
    egress, image,
    instance::{self, Change, create, exec},
    output::Output,
};

const CONTEXT: &str = "/context";

const OUTPUT: &str = "/out/image.tar";

// The sandbox stops after this long, so a build whose client went away
// doesn't hold its room.
const BUILD_LIFETIME: Duration = Duration::from_hours(1);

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
        default_value = "Dockerfile",
        help = "The Dockerfile, relative to the context"
    )]
    dockerfile: String,

    #[arg(long, help = "The Dockerfile stage to build")]
    target: Option<String>,

    #[arg(long = "build-arg", value_name = "NAME=VALUE")]
    build_args: Vec<String>,

    #[arg(long, help = "Also push the built image to this registry reference")]
    push: Option<RegistryReference>,

    #[arg(
        long,
        help = "Where the build may connect, for base images and packages; `none` by default"
    )]
    egress: Option<EgressPolicy>,

    #[arg(long, conflicts_with = "egress")]
    egress_policy: Option<String>,

    #[arg(long, default_value_t = 2)]
    cpus: u8,

    #[arg(long, default_value_t = 4096)]
    memory_mib: u32,

    #[arg(long, default_value_t = 20 * 1024, help = "The sandbox's writable disk")]
    disk_mib: u32,
}

// Builds in a sandbox of the project: the context as a bundle, BuildKit from
// the daemon's guest assets, the output streamed here, and the result copied
// out and imported. The sandbox goes whether the build passed or not.
pub(crate) async fn run(mut args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let build_args = parse::pairs(
        "--build-arg",
        "NAME=VALUE",
        mem::take(&mut args.build_args),
        |value| Ok(value.to_owned()),
    )?;
    let egress = match &args.egress_policy {
        Some(selector) => egress::selection(client, selector).await?,
        None => args.egress.unwrap_or_default(),
    };
    let context = client.import_bundle(&args.directory).await?;
    output.progress(format_args!("build context bundle {}", context.id));
    let preparation: Preparation = client
        .post(
            route::BUILD_IMAGES,
            &BuildImageRequest {
                request_id: RequestId::new(),
            },
        )
        .await?;
    image::wait_preparation(client, preparation, output).await?;

    let mut launch = Launch::new(BUILD_IMAGE.to_owned());
    launch.bundles = vec![Mount {
        bundle: context.id,
        target: CONTEXT.to_owned(),
    }];
    launch.egress = egress;
    launch.lifetime_ms = Some(millis(BUILD_LIFETIME));
    launch.runtime = Runtime::Firecracker;
    launch.resources = Resources {
        vcpus: args.cpus,
        memory_mib: args.memory_mib,
        writable_mib: args.disk_mib,
        ..Resources::default()
    };
    let request = RequestId::new().to_string();
    let run = RunSpec {
        name: format!("build-{}", &request[..8]).parse()?,
        auto_remove: true,
        sleep_after_ms: None,
        standby: Standby::None,
        standby_every_ms: None,
        launch,
    };
    let sandbox = create::start(client, run, output).await?;
    let built = build(client, &sandbox, &args, build_args, output).await;
    let stopped = instance::change(
        client,
        sandbox.id,
        Change::Stop,
        RequestId::new(),
        None,
        output,
    )
    .await;
    let code = built?;
    stopped?;
    Ok(code)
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
    if exec::streamed(client, sandbox, argv).await? != ExitCode::SUCCESS {
        return Err(Error::invalid(
            "the build failed; BuildKit's output is above",
        ));
    }

    let staging = tempfile::tempdir()?;
    let archive = staging.path().join("image.tar");
    client
        .copy_out(
            &route::instance_files(sandbox.id),
            RequestId::new(),
            Some(sandbox.attempt),
            OUTPUT.as_bytes().to_vec(),
            &archive,
        )
        .await?;
    image::import(
        client,
        image::Import {
            request_id: RequestId::new(),
            archive,
            name: args.name.clone(),
            reference: None,
            runtime: Runtime::Firecracker,
        },
        output,
    )
    .await?;
    match &args.push {
        Some(reference) => image::push(client, args.name.clone(), reference.clone(), output).await,
        None => Ok(ExitCode::SUCCESS),
    }
}
