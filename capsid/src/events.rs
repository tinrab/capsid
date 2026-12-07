use std::{io::Write, process::ExitCode, str::FromStr};

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{
    api::route,
    event::{Event, Kind, MAX_LIMIT, Page},
};
use clap::Args;

use crate::output;

// How long one read of `--follow` waits for news; the daemon caps it.
const FOLLOW_WAIT_MS: u64 = 30_000;

#[derive(Args)]
pub(crate) struct EventsArgs {
    // Only events of this kind; repeat for several.
    #[arg(long = "kind", value_parser = Kind::from_str)]
    kinds: Vec<Kind>,

    // Only events of records with this name.
    #[arg(long)]
    name: Option<String>,

    // Start after this sequence, such as the last one a previous read printed.
    #[arg(long)]
    after: Option<u64>,

    // Keep printing events as they happen.
    #[arg(short, long)]
    follow: bool,
}

pub(crate) async fn run(args: EventsArgs, client: &Client, json: bool) -> Result<ExitCode> {
    let mut after = args.after;
    let mut printed = Vec::new();
    if !json {
        writeln!(
            output::stdout().lock(),
            "SEQUENCE\tTIME\tPROJECT\tKIND\tNAME\tCHANGE\tSTATE\tDETAILS"
        )?;
    }

    loop {
        let wait_ms = args.follow.then_some(FOLLOW_WAIT_MS);
        let page: Page = client.get(&path(&args, after, wait_ms)).await?;
        if page.truncated {
            eprintln!(
                "events after {} were dropped before this read; re-read the records you follow",
                after.unwrap_or_default()
            );
        }

        let full = page.events.len() >= usize::try_from(MAX_LIMIT).unwrap_or(usize::MAX);
        after = Some(page.next);
        if args.follow {
            print(&page.events, json)?;
            continue;
        }

        printed.extend(page.events);
        if !full {
            break;
        }
    }

    if json {
        output::print_json(&printed)?;
    } else {
        print(&printed, false)?;
    }
    Ok(ExitCode::SUCCESS)
}

fn path(args: &EventsArgs, after: Option<u64>, wait_ms: Option<u64>) -> String {
    let mut query = vec![format!("limit={MAX_LIMIT}")];
    if !args.kinds.is_empty() {
        let kinds = args
            .kinds
            .iter()
            .map(|kind| kind.as_str())
            .collect::<Vec<_>>();
        query.push(format!("kinds={}", kinds.join(",")));
    }

    if let Some(name) = &args.name {
        query.push(format!("name={name}"));
    }

    if let Some(after) = after {
        query.push(format!("after={after}"));
    }

    if let Some(wait_ms) = wait_ms {
        query.push(format!("wait_ms={wait_ms}"));
    }
    format!("{}?{}", route::EVENTS, query.join("&"))
}

// Following with `--json` prints one event per line.
fn print(events: &[Event], json: bool) -> std::io::Result<()> {
    let mut out = output::stdout().lock();
    for event in events {
        if json {
            output::json(&mut out, event, false)?;
            continue;
        }

        let details = event
            .details
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join("; ");
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            event.sequence,
            event.at.timestamp(),
            event.project_name.as_deref().unwrap_or("-"),
            event.kind,
            event.name.as_deref().unwrap_or("-"),
            event.change,
            event.state,
            if details.is_empty() { "-" } else { &details },
        )?;
    }
    out.flush()
}
