use std::{env, num::NonZeroU8, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{Launch, Resources, Runtime, gpu};
use clap::Args;

use crate::{
    batch::{Batch, BatchArgs},
    blender::{IMAGE, OFFLINE, WORKING_DIRECTORY},
    dataset,
    egress::EgressArgs,
    image::steps::pulled,
    output::Output,
    runtime,
    tree::{self, Selection, Source},
};

const SOURCES: &str = "blender-src";

const OUTPUTS: &str = "blender-out";

// How many earlier uploads stay, so that the next one sends only what changed
// since any of them.
const KEPT_UPLOADS: usize = 50;

#[derive(Args)]
#[command(mut_arg("egress", |arg| arg.help(
    "Where the runs may connect: `none`, which is the default and puts Blender into its offline mode, or `public`"
)))]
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

    #[command(flatten)]
    egress: EgressArgs,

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

pub(crate) async fn run(client: &Client, args: RunArgs, output: Output) -> Result<ExitCode> {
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
    if !args.egress.has_network() {
        argv.push(OFFLINE.to_owned());
    }

    argv.extend(["--python-exit-code".to_owned(), "1".to_owned()]);
    argv.extend(args.arguments.iter().cloned());
    argv
}

async fn launch(client: &Client, args: &RunArgs, output: Output) -> Result<Launch> {
    let runtime = runtime::choose(client, args.runtime, args.gpu.is_some()).await?;
    pulled(client, &args.image, runtime, output).await?;
    let mut launch = Launch::new(args.image.clone());
    launch.working_directory = Some(WORKING_DIRECTORY.to_owned());
    launch.runtime = runtime;
    launch.egress = args
        .egress
        .clone()
        .choice(client)
        .await?
        .unwrap_or_default();
    launch.resources = Resources {
        vcpus: args.cpus.get(),
        memory_mib: args.memory_mib,
        writable_mib: args.writable_mib,
        gpu: args.gpu.clone(),
        ..Resources::default()
    };
    Ok(launch)
}
