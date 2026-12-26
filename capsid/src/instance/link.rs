use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    Selector,
    api::route,
    edge::links::{CreateLink, Link, LinkKind},
};
use clap::Args;

use crate::{cli::parse, output::Output};

#[derive(Args)]
pub(crate) struct LinkArgs {
    #[arg(help = "A sandbox with a screen, such as a browser")]
    target: Selector,

    #[command(flatten)]
    kind: KindArgs,

    #[arg(
        long,
        value_parser = parse::duration,
        default_value = "1h",
        help = "How long the link works, with a unit, up to 12h"
    )]
    ttl: Duration,

    #[arg(
        long = "embed",
        value_name = "ORIGIN",
        help = "An origin whose pages may show the screen in a frame, such as https://app.example.com; repeat for several"
    )]
    embed: Vec<String>,
}

#[derive(Args)]
#[group(required = true, multiple = false)]
struct KindArgs {
    #[arg(long, help = "The link shows the screen and nothing more")]
    view: bool,

    #[arg(long, help = "The link shows the screen and takes the mouse and keys")]
    control: bool,

    #[arg(
        long,
        help = "The link is the DevTools address of a browser, for Playwright and other programs"
    )]
    devtools: bool,
}

impl KindArgs {
    fn kind(&self) -> LinkKind {
        if self.view {
            LinkKind::View
        } else if self.control {
            LinkKind::Control
        } else {
            LinkKind::Devtools
        }
    }
}

pub(crate) async fn run(args: LinkArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let request = CreateLink {
        kind: args.kind.kind(),
        ttl_ms: millis(args.ttl),
        embed: args.embed.into_iter().collect(),
    };
    let link: Link = client
        .post(&route::instance_links(&args.target), &request)
        .await?;
    output.line(&link, &link.url)?;
    Ok(ExitCode::SUCCESS)
}
