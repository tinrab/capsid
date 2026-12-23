use std::process::ExitCode;

use capsid_client::{Client, Query};
use capsid_error::Result;
use capsid_model::{
    api::route,
    price::{Change, Level, SetRequest},
    time::UnixMillis,
};
use clap::Subcommand;

use crate::{
    cli::ProjectTarget,
    output::{Output, Table},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Set prices, such as gpu_seconds.h100-80gb=0.0011, from the current hour or a later one; ITEM=inherit takes the price above again"
    )]
    Set {
        #[arg(
            id = "for",
            long = "for",
            value_name = "PROJECT",
            help = "The project that pays them, with the projects below it; the whole cluster without one"
        )]
        project: Option<ProjectTarget>,

        #[arg(
            long,
            value_name = "TIME",
            help = "The hour they apply from, such as 2027-01-01T00:00:00Z"
        )]
        from: Option<UnixMillis>,

        #[arg(required = true, value_name = "ITEM=PRICE")]
        prices: Vec<Change>,
    },

    #[command(
        about = "List the prices that apply to a project: its own first, then those above it, then the cluster's"
    )]
    Ls {
        #[arg(
            id = "for",
            long = "for",
            value_name = "PROJECT",
            help = "The project whose prices to list"
        )]
        project: Option<ProjectTarget>,
    },
}

fn table(levels: &[Level]) -> Table {
    let mut table = Table::new("SET ON\tITEM\tFROM\tPRICE");
    for level in levels {
        let on = level
            .project
            .map_or_else(|| "above".to_owned(), |project| project.to_string());
        for price in &level.prices {
            let amount = price
                .price
                .map_or_else(|| "inherit".to_owned(), |amount| amount.to_string());
            table.row(format_args!(
                "{on}\t{}\t{}\t{amount}",
                price.item,
                price.from.timestamp()
            ));
        }
    }
    table
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    let levels = match command {
        Command::Set {
            project,
            from,
            prices,
        } => {
            let request = SetRequest {
                project: project.map(ProjectTarget::into_named),
                from,
                prices,
            };
            vec![client.post(route::PRICES, &request).await?]
        }
        Command::Ls { project } => {
            let query = Query::new(route::PRICES)
                .with_some("project", project.map(ProjectTarget::into_named));
            client.get(&query.into_path()).await?
        }
    };
    output.table(&levels, table(&levels))?;
    Ok(ExitCode::SUCCESS)
}
