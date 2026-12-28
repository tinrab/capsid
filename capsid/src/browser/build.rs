use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{EgressPolicy, Runtime};
use clap::Args;
use tokio::fs;

use crate::{build, output::Output};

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
pub(crate) struct BuildArgs {
    #[arg(
        short = 't',
        long = "tag",
        default_value = NAME,
        help = "The name to import the built image under"
    )]
    name: String,

    #[arg(
        long,
        help = "The egress policy of the build, by name or ID:REVISION, instead of public egress; it needs Docker Hub, deb.debian.org, and registry.npmjs.org"
    )]
    egress_policy: Option<String>,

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

    let egress = args.egress_policy.is_none().then_some(EgressPolicy::Public);
    let directory = context.path().to_owned();
    let args = build::BuildArgs::new(
        directory,
        args.name,
        egress,
        args.egress_policy,
        args.runtime,
    );
    build::run(args, client, output).await
}
