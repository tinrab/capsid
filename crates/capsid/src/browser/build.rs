use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use clap::Args;
use tokio::fs;

use crate::{
    build::{self, Options},
    output::Output,
};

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
        help = "The name that gets the image as its next version"
    )]
    name: String,

    #[command(flatten)]
    options: Options,
}

pub(crate) async fn run(mut args: BuildArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let context = tempfile::tempdir()?;
    for (name, content) in FILES {
        fs::write(context.path().join(name), content).await?;
    }

    args.options.egress = args.options.egress.or_public();
    let directory = context.path().to_owned();
    build::build_own(client, args.name, directory, args.options, output).await
}
