use std::{process::ExitCode, time::Duration};

use capsid_client::{Client, Query};
use capsid_error::Result;
use capsid_model::{TokenId, activity::Entry, api::route};
use clap::Args;

use crate::{
    cli::parse,
    output::{Output, Table},
};

#[derive(Args)]
pub(crate) struct ActivityArgs {
    #[arg(long, help = "Only the requests of this token")]
    token: Option<TokenId>,

    #[arg(
        long,
        value_parser = parse::duration,
        help = "How far back to read, such as 2h or 7d"
    )]
    since: Option<Duration>,

    #[arg(long, help = "The most requests to list")]
    limit: Option<u32>,
}

pub(crate) async fn run(args: ActivityArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let query = Query::new(route::ACTIVITY)
        .with_some("token", args.token)
        .with_some("since", args.since.map(parse::since))
        .with_some("limit", args.limit);
    let entries: Vec<Entry> = client.get(&query.into_path()).await?;
    let mut table = Table::new("TIME\tPRINCIPAL\tPROJECT\tREQUEST\tREQUEST ID\tSTATUS");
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
