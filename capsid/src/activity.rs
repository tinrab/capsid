use std::{io::Write, process::ExitCode};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{TokenId, activity::Entry, api::route, time::UnixMillis};
use clap::Args;

use crate::{output, token::parse_ttl};

#[derive(Args)]
pub(crate) struct ActivityArgs {
    #[arg(long)]
    token: Option<TokenId>,

    // How far back to read, such as 2h or 7d.
    #[arg(long, value_parser = parse_ttl)]
    since: Option<u64>,

    #[arg(long)]
    limit: Option<u32>,
}

pub(crate) async fn run(args: ActivityArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let mut query = Vec::new();
    if let Some(token) = args.token {
        query.push(format!("token={token}"));
    }

    if let Some(since) = args.since {
        let since = UnixMillis::now().as_ms().saturating_sub(since);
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
    output::show(json, &entries, |out| {
        writeln!(out, "TIME\tPRINCIPAL\tPROJECT\tREQUEST\tREQUEST_ID\tSTATUS")?;
        for entry in &entries {
            writeln!(
                out,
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
            )?;
        }
        Ok(())
    })?;
    Ok(ExitCode::SUCCESS)
}
