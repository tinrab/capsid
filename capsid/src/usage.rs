use std::{process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_error::Result;
use capsid_model::{
    api::route,
    usage::{Export, Grouping, MILLI, Total},
};
use clap::{Args, Subcommand};

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Args)]
pub(crate) struct UsageArgs {
    #[arg(
        long,
        value_parser = parse::duration,
        help = "How far back to read, such as 2h or 7d; usage is kept for 35 days"
    )]
    since: Option<Duration>,

    #[arg(
        long,
        default_value = "meter",
        help = "What to add amounts up by: meter, owner, function, gpu, tag, hour, or child"
    )]
    by: Grouping,

    #[arg(
        long,
        value_name = "KEY",
        required_if_eq("by", "tag"),
        help = "The tag whose values --by tag adds up"
    )]
    tag: Option<String>,

    #[arg(
        long,
        help = "Also show what it costs at the prices that apply to the project"
    )]
    cost: bool,

    #[command(subcommand)]
    command: Option<UsageCommand>,
}

#[derive(Subcommand)]
enum UsageCommand {
    #[command(
        about = "Print the closed hours of the project and those below it after a cursor, for a billing system; pass the reply's `next` as --after to read on"
    )]
    Export {
        #[arg(long, help = "The cursor to read on from")]
        after: Option<u64>,
    },
}

// Thousandths as a decimal.
fn amount(milli: u64) -> String {
    format!("{}.{:03}", milli / MILLI, milli % MILLI)
}

pub(crate) async fn run(args: UsageArgs, client: &Client, output: Output) -> Result<ExitCode> {
    if let Some(UsageCommand::Export { after }) = args.command {
        let query = Query::new(route::USAGE_EXPORT).with_some("after", after);
        let export: Export = client.get(&query.into_path()).await?;
        output.describe(&export)?;
        return Ok(ExitCode::SUCCESS);
    }

    let query = Query::new(route::USAGE)
        .with("by", args.by)
        .with_some("from", args.since.map(parse::since))
        .with_some("tag", args.tag);
    let totals: Vec<Total> = client.get(&query.into_path()).await?;
    let mut table = Table::new(if args.cost {
        "METER\tGROUP\tAMOUNT\tCOST"
    } else {
        "METER\tGROUP\tAMOUNT"
    });
    for total in &totals {
        let group = match (&total.name, total.hour) {
            (Some(name), _) => name.clone(),
            (None, Some(hour)) => hour.timestamp(),
            (None, None) => "-".to_owned(),
        };
        let used = amount(total.milli);
        if args.cost {
            let cost = total
                .cost
                .map_or_else(|| "-".to_owned(), |cost| cost.to_string());
            table.row(format_args!("{}\t{group}\t{used}\t{cost}", total.meter));
        } else {
            table.row(format_args!("{}\t{group}\t{used}", total.meter));
        }
    }

    output.table(&totals, table)?;
    Ok(ExitCode::SUCCESS)
}
