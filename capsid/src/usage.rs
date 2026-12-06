use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    api::route,
    time::UnixMillis,
    usage::{Export, Grouping, MILLI, Total},
};
use clap::{Args, Subcommand};

use crate::{output, token::parse_ttl};

// What the selected project used, or every project with --all-projects.
#[derive(Args)]
pub(crate) struct UsageArgs {
    // How far back to read, such as 2h or 7d; usage is kept for 35 days.
    #[arg(long, value_parser = parse_ttl)]
    since: Option<u64>,

    #[arg(long, default_value = "meter")]
    by: Grouping,

    #[command(subcommand)]
    command: Option<UsageCommand>,
}

#[derive(Subcommand)]
enum UsageCommand {
    // Closed hours of every project after a cursor, for a billing system; pass
    // the reply's `next` as --after to read on.
    Export {
        #[arg(long)]
        after: Option<u64>,
    },
}

// Thousandths as a decimal.
fn amount(milli: u64) -> String {
    format!("{}.{:03}", milli / MILLI, milli % MILLI)
}

pub(crate) async fn run(args: UsageArgs, client: &Client, json: bool) -> Result<ExitCode> {
    if let Some(UsageCommand::Export { after }) = args.command {
        let path = match after {
            Some(after) => format!("{}?after={after}", route::USAGE_EXPORT),
            None => route::USAGE_EXPORT.to_owned(),
        };
        let export: Export = client.get(&path).await?;
        output::describe(json, &export)?;
        return Ok(ExitCode::SUCCESS);
    }

    let mut query = vec![format!("by={}", args.by)];
    if let Some(since) = args.since {
        let from = UnixMillis::now().as_ms().saturating_sub(since);
        query.push(format!("from={from}"));
    }

    let path = format!("{}?{}", route::USAGE, query.join("&"));
    let totals: Vec<Total> = client.get(&path).await?;
    output::show(json, &totals, |out| {
        writeln!(out, "METER\tGROUP\tAMOUNT")?;
        for total in &totals {
            let group = match (&total.name, total.hour) {
                (Some(name), _) => name.clone(),
                (None, Some(hour)) => hour.timestamp(),
                (None, None) => "-".to_owned(),
            };
            writeln!(out, "{}\t{group}\t{}", total.meter, amount(total.milli))?;
        }
        Ok(())
    })?;
    Ok(ExitCode::SUCCESS)
}
