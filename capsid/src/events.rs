use std::{
    io::{self, Write},
    process::ExitCode,
    str::FromStr,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::Result;
use capsid_model::{
    api::route,
    event::{Event, Kind, MAX_LIMIT, Page},
};
use clap::Args;

use crate::{
    conversion::to_usize,
    output::{self, Output},
};

// How long one read of `--follow` waits for news; the daemon caps it.
const FOLLOW_WAIT: Duration = Duration::from_secs(30);

#[derive(Args)]
pub(crate) struct EventsArgs {
    #[arg(long = "kind", value_parser = Kind::from_str, help = "Only events of this kind; repeat for several")]
    kinds: Vec<Kind>,

    #[arg(long, help = "Only events of records with this name")]
    name: Option<String>,

    #[arg(
        long,
        help = "Start after this sequence, such as the last one a previous read printed"
    )]
    after: Option<u64>,

    #[arg(short, long, help = "Keep printing events as they happen")]
    follow: bool,
}

pub(crate) async fn run(args: EventsArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let mut after = args.after;
    let mut printed = Vec::new();
    if !output.json {
        writeln!(
            output::stdout().lock(),
            "SEQUENCE\tTIME\tPROJECT\tKIND\tNAME\tCHANGE\tSTATE\tDETAILS"
        )?;
    }

    loop {
        let wait_ms = args.follow.then(|| millis(FOLLOW_WAIT));
        let page: Page = client.get(&path(&args, after, wait_ms)).await?;
        if page.truncated {
            eprintln!(
                "events after {} were dropped before this read; re-read the records you follow",
                after.unwrap_or_default()
            );
        }

        let full = page.events.len() >= to_usize(MAX_LIMIT, "event page limit")?;
        after = Some(page.next);
        if args.follow {
            print(&page.events, output)?;
            continue;
        }

        printed.extend(page.events);
        if !full {
            break;
        }
    }

    if output.json {
        output::print_json(&printed)?;
    } else {
        print(&printed, output)?;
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
fn print(events: &[Event], output: Output) -> io::Result<()> {
    let mut out = output::stdout().lock();
    for event in events {
        if output.json {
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
