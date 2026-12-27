use std::{collections::BTreeSet, env, num::NonZeroU8, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{EgressPolicy, Launch, Resources, Runtime, api::route, gpu};
use clap::{Args, Subcommand};

use crate::{
    batch::{Batch, BatchArgs},
    dataset,
    image::steps::pulled,
    output::Output,
    tree::{self, Selection, Source},
};

// The official archive of Blender on Debian, from Docker Hub.
const IMAGE: &str = "docker.io/blendergrid/blender:5.3.1@sha256:48f93f30b32dc3e459ab2683d17ec74beb6128cd3ad5af5843c500a36faedd6b";

const WORKING_DIRECTORY: &str = "/work";

const SOURCES: &str = "blender-src";

const OUTPUTS: &str = "blender-out";

// How many earlier uploads stay, so that the next one sends only what changed
// since any of them.
const KEPT_UPLOADS: usize = 50;

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Run Blender in the background on the files of this directory, once or once per input"
    )]
    Run(Box<RunArgs>),
}

#[derive(Args)]
pub(crate) struct RunArgs {
    #[arg(
        long,
        value_name = "PATH",
        help = "Upload only this path of the current directory, which keeps its place; repeat for several"
    )]
    only: Vec<String>,

    #[command(flatten)]
    batch: BatchArgs,

    #[arg(long, default_value_t = NonZeroU8::MIN, help = "The CPUs of each run")]
    cpus: NonZeroU8,

    #[arg(long, default_value_t = 2048, help = "The memory of each run")]
    memory_mib: u32,

    #[arg(
        long,
        default_value_t = 2048,
        help = "The disk space of each run for what it writes, --out included"
    )]
    writable_mib: u32,

    #[arg(
        long,
        help = "GPUs, such as any or h100-80gb:1; the run then takes gVisor"
    )]
    gpu: Option<gpu::Request>,

    #[arg(
        long,
        help = "The runtime; firecracker by default, or gvisor with --gpu or if no worker has KVM"
    )]
    runtime: Option<Runtime>,

    #[arg(
        long,
        default_value = "none",
        help = "What the runs may reach; without a network, Blender runs in offline mode"
    )]
    egress: EgressPolicy,

    #[arg(
        long,
        default_value = IMAGE,
        hide_default_value = true,
        help = "An image that has Blender; one with Blender 5.3.1 by default"
    )]
    image: String,

    #[arg(
        long,
        help = "The path of Blender in the image, if the image starts something else"
    )]
    program: Option<String>,

    #[arg(
        trailing_var_arg = true,
        required_unless_present = "attach",
        value_name = "BLENDER_ARGS",
        help = "What follows `blender -b`"
    )]
    arguments: Vec<String>,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Run(args) => start(client, *args, output).await,
    }
}

async fn start(client: &Client, args: RunArgs, output: Output) -> Result<ExitCode> {
    for path in &args.only {
        tree::check_path(path, "--only")?;
    }

    let batch = Batch {
        client,
        args: &args.batch,
        source: Source {
            root: env::current_dir()?,
            selection: Selection {
                only: args.only.clone(),
                ..Selection::default()
            },
            dataset: SOURCES.parse()?,
        },
        outputs: OUTPUTS.parse()?,
        working_directory: WORKING_DIRECTORY.to_owned(),
        entrypoint: args.program.clone(),
        argv: arguments(&args),
        prefix: "blender".to_owned(),
        command: "capsid blender run",
        output,
    };
    batch
        .run(async || {
            dataset::keep_newest(client, &SOURCES.parse()?, KEPT_UPLOADS).await?;
            launch(client, &args, output).await
        })
        .await
}

// A script that fails would otherwise leave Blender's exit status at 0.
fn arguments(args: &RunArgs) -> Vec<String> {
    let mut argv = vec!["-b".to_owned()];
    if args.egress == EgressPolicy::None {
        argv.push("--offline-mode".to_owned());
    }

    argv.extend(["--python-exit-code".to_owned(), "1".to_owned()]);
    argv.extend(args.arguments.iter().cloned());
    argv
}

// Workers without KVM offer gVisor alone.
async fn offered(client: &Client) -> Result<Runtime> {
    let runtimes: BTreeSet<Runtime> = client.get(route::RUNTIMES).await?;
    let only_gvisor =
        runtimes.contains(&Runtime::Gvisor) && !runtimes.contains(&Runtime::Firecracker);
    Ok(if only_gvisor {
        Runtime::Gvisor
    } else {
        Runtime::Firecracker
    })
}

async fn launch(client: &Client, args: &RunArgs, output: Output) -> Result<Launch> {
    let runtime = match (args.runtime, &args.gpu) {
        (Some(runtime), _) => runtime,
        (None, Some(_)) => Runtime::Gvisor,
        (None, None) => offered(client).await?,
    };
    pulled(client, &args.image, runtime, output).await?;
    let mut launch = Launch::new(args.image.clone());
    launch.working_directory = Some(WORKING_DIRECTORY.to_owned());
    launch.runtime = runtime;
    launch.egress = args.egress;
    launch.resources = Resources {
        vcpus: args.cpus.get(),
        memory_mib: args.memory_mib,
        writable_mib: args.writable_mib,
        gpu: args.gpu.clone(),
        ..Resources::default()
    };
    Ok(launch)
}
