use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    LinkId, Selector,
    api::route,
    edge::links::{CreateLink, Link, LinkKind, LiveLink},
};
use clap::{Args, Subcommand};

use crate::{
    cli::{TargetArgs, parse},
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Make a link that opens a sandbox's screen, or the DevTools of its browser, to whoever has it"
    )]
    Create(CreateArgs),

    #[command(about = "List the links to a sandbox that still work")]
    Ls(TargetArgs),

    #[command(about = "End a link, and the connections it opened")]
    Rm(RemoveArgs),
}

#[derive(Args)]
pub(crate) struct CreateArgs {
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

#[derive(Args)]
pub(crate) struct RemoveArgs {
    #[arg(help = "The sandbox the link leads to")]
    target: Selector,

    #[arg(help = "The link's ID, as `capsid link ls` shows it")]
    id: LinkId,
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create(args) => create(args, client, output).await?,
        Command::Ls(args) => {
            let path = route::instance_links(&args.target);
            let links: Vec<LiveLink> = client.get(&path).await?;
            let mut table = Table::new("ID\tKIND\tCREATED BY\tCREATED\tEXPIRES");
            for link in &links {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    link.id,
                    link.kind,
                    link.created_by,
                    link.created_at.timestamp(),
                    link.expires_at.timestamp()
                ));
            }

            output.table(&links, table)?;
        }
        Command::Rm(RemoveArgs { target, id }) => {
            let path = route::instance_link_remove(target, id);
            let link: LiveLink = client.post_empty(&path).await?;
            output.line(&link, link.id)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

async fn create(args: CreateArgs, client: &Client, output: Output) -> Result<()> {
    let request = CreateLink {
        kind: args.kind.kind(),
        ttl_ms: millis(args.ttl),
        embed: args.embed.into_iter().collect(),
    };
    let link: Link = client
        .post(&route::instance_links(&args.target), &request)
        .await?;
    output.line(&link, &link.url)?;
    Ok(())
}
