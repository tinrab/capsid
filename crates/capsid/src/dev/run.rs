use std::{path::PathBuf, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{Egress, Launch, gpu};

use crate::{
    batch::{Batch, BatchArgs},
    dev::{
        Found, build,
        instance::{self, InstanceArgs},
        tags,
    },
    egress::EgressArgs,
    image::steps::StepOptions,
    instance::local,
    output::Output,
};

#[derive(clap::Args)]
#[command(mut_arg("egress", |arg| arg.help(
    "Where the runs may connect: `public`, which is the default, or `none`; the profile still bounds it"
)))]
pub(crate) struct RunArgs {
    #[command(flatten)]
    selected: InstanceArgs,

    #[command(flatten)]
    batch: BatchArgs,

    #[arg(
        long,
        help = "GPUs, such as any or h100-80gb:1; the run takes gVisor unless the file names a runtime"
    )]
    gpu: Option<gpu::Request>,

    #[arg(
        long,
        conflicts_with_all = ["instance", "items", "count", "attach"],
        help = "Run on this machine, through the daemon that `run --local` uses"
    )]
    local: bool,

    #[arg(
        long,
        env = "CAPSID_GUEST_ASSETS",
        help = "The guest asset bundle a --local run starts"
    )]
    guest_assets: Option<PathBuf>,

    #[command(flatten)]
    egress: EgressArgs,

    #[arg(trailing_var_arg = true, required_unless_present = "attach")]
    command: Vec<String>,
}

pub(crate) async fn run(
    client: &Client,
    found: &Found,
    args: RunArgs,
    output: Output,
) -> Result<ExitCode> {
    if args.local {
        let assets = local::guest_assets(args.guest_assets.clone())?;
        return local::with_daemon(&assets, async |client| {
            start(client, found, &args, output).await
        })
        .await;
    }

    let client = instance::enter(client, found, args.selected.instance.clone()).await?;
    start(&client, found, &args, output).await
}

async fn start(client: &Client, found: &Found, args: &RunArgs, output: Output) -> Result<ExitCode> {
    let batch = Batch {
        client,
        args: &args.batch,
        source: found.tree()?,
        outputs: found.outputs()?,
        working_directory: found.file.environment.working_directory.clone(),
        entrypoint: args.command.first().cloned(),
        argv: args.command.iter().skip(1).cloned().collect(),
        prefix: format!("dev-{}", found.name()),
        command: "capsid dev run",
        output,
    };
    batch
        .run(async || launch(client, found, args, output).await)
        .await
}

async fn launch(client: &Client, found: &Found, args: &RunArgs, output: Output) -> Result<Launch> {
    let lock = found.lock()?;
    let runtime = found.runtime(client, args.gpu.is_some()).await?;
    let image = build::build(
        client,
        found,
        &lock,
        runtime,
        StepOptions::default(),
        output,
    )
    .await?;
    let mut launch = found.launch(image, &lock, runtime, args.gpu.clone());
    launch.egress = args
        .egress
        .clone()
        .choice(client)
        .await?
        .unwrap_or(Egress::Public);
    launch.tags = tags(found, None)?;
    Ok(launch)
}
