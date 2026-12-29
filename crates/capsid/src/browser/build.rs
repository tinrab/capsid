use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::Runtime;
use clap::Args;
use tokio::fs;

use crate::{build, egress::EgressArgs, output::Output};

pub(crate) const NAME: &str = "browser";

const FILES: [(&str, &str); 7] = [
    ("Dockerfile", include_str!("image/Dockerfile")),
    ("client.mjs", include_str!("image/client.mjs")),
    ("driver.mjs", include_str!("image/driver.mjs")),
    ("policy.json", include_str!("image/policy.json")),
    ("relay.mjs", include_str!("image/relay.mjs")),
    ("start", include_str!("image/start")),
    ("tabs.mjs", include_str!("image/tabs.mjs")),
];

#[derive(Args)]
#[command(mut_arg("egress", |arg| arg.help(
    "Where the build may connect: `public` by default; it needs Docker Hub, deb.debian.org, and registry.npmjs.org"
)))]
pub(crate) struct BuildArgs {
    #[arg(
        short = 't',
        long = "tag",
        default_value = NAME,
        help = "The name to import the built image under"
    )]
    name: String,

    #[command(flatten)]
    egress: EgressArgs,

    #[arg(
        long,
        help = "The runtime to build in and for; firecracker by default, or gvisor if no worker has KVM"
    )]
    runtime: Option<Runtime>,
}

pub(crate) async fn run(args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let context = tempfile::tempdir()?;
    for (name, content) in FILES {
        fs::write(context.path().join(name), content).await?;
    }

    let directory = context.path().to_owned();
    let args = build::BuildArgs::new(directory, args.name, args.egress.or_public(), args.runtime);
    build::run(args, client, output).await
}
