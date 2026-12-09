use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{TokenId, activity::Entry, api::route, time::UnixMillis};
use clap::Args;

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Args)]
pub(crate) struct ActivityArgs {
    #[arg(long)]
    token: Option<TokenId>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How far back to read, such as 2h or 7d"
    )]
    since: Option<Duration>,

    #[arg(long)]
    limit: Option<u32>,
}

pub(crate) async fn run(args: ActivityArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let mut query = Vec::new();
    if let Some(token) = args.token {
        query.push(format!("token={token}"));
    }

    if let Some(since) = args.since {
        // A span longer than the epoch reads from its start.
        let since = UnixMillis::now().as_ms().saturating_sub(millis(since));
        query.push(format!("since={since}"));
    }

    if let Some(limit) = args.limit {
        query.push(format!("limit={limit}"));
    }

    let path = if query.is_empty() {
        route::ACTIVITY.to_owned()
    } else {
        format!("{}?{}", route::ACTIVITY, query.join("&"))
    };
    let entries: Vec<Entry> = client.get(&path).await?;
    let mut table = Table::new("TIME\tPRINCIPAL\tPROJECT\tREQUEST\tREQUEST_ID\tSTATUS");
    for entry in &entries {
        table.row(format_args!(
            "{}\t{}\t{}\t{} {}\t{}\t{}",
            entry.at.timestamp(),
            entry.principal,
            entry.project_name.as_deref().unwrap_or("-"),
            entry.method,
            entry.path,
            entry
                .request_id
                .map_or_else(|| "-".to_owned(), |id| id.to_string()),
            entry.status
        ));
    }

    output.table(&entries, table)?;
    Ok(ExitCode::SUCCESS)
}
