use std::{
    io::{self, Read, Write},
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_core::{ErrorReport, millis};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Validate,
    api::route,
    ledger::{
        AppendRequest, Appended, CreateRequest, Ledger, Limits, Page, Snapshot, SnapshotRequest,
        Spec,
    },
};
use clap::Subcommand;

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{self, Output, Table},
};

const FOLLOW_WAIT: Duration = Duration::from_secs(10);

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(long)]
        max_entries: Option<u64>,

        #[arg(long)]
        max_bytes: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: String,

        #[command(flatten)]
        request: RequestArgs,
    },

    Append {
        target: String,

        data: Option<String>,

        #[arg(long)]
        expect_next: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Snapshot {
        target: String,

        #[arg(long)]
        index: u64,

        data: Option<String>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Read {
        target: String,

        #[arg(long, default_value_t = 1)]
        from: u64,

        #[arg(long)]
        follow: bool,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            max_entries,
            max_bytes,
            request,
        } => create(client, name, max_entries, max_bytes, request, output).await?,
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let ledger: Ledger = client
                .get(&route::ledger(route::ledger_target(args.target.as_str())?))
                .await?;
            output.describe(&ledger)?;
        }
        Command::Rm { target, request } => remove(client, target, request, output).await?,
        Command::Append {
            target,
            data,
            expect_next,
            request,
        } => append(client, target, data, expect_next, request, output).await?,
        Command::Snapshot {
            target,
            index,
            data,
            request,
        } => snapshot(client, target, index, data, request, output).await?,
        Command::Read {
            target,
            from,
            follow,
        } => read(client, &target, from, follow).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn snapshot(
    client: &Client,
    target: String,
    index: u64,
    data: Option<String>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = SnapshotRequest {
        request_id: request.announce("ledger snapshot", output),
        index,
        data: json_argument(data)?,
        lease: None,
    };
    request.encoded()?;
    let path = route::ledger_snapshot(route::ledger_target(&target)?);
    let snapshot: Snapshot = client.post(&path, &request).await?;
    output.show(&snapshot, |out| writeln!(out, "{}", snapshot.index))?;
    Ok(())
}

async fn append(
    client: &Client,
    target: String,
    data: Option<String>,
    expect_next: Option<u64>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = AppendRequest {
        request_id: request.announce("ledger append", output),
        data: json_argument(data)?,
        expected_next: expect_next,
        lease: None,
    };
    request.encoded()?;
    let path = route::ledger_entries(route::ledger_target(&target)?);
    let appended: Appended = client.post(&path, &request).await?;
    output.show(&appended, |out| writeln!(out, "{}", appended.index))?;
    Ok(())
}

async fn remove(
    client: &Client,
    target: String,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = IdempotentRequest {
        request_id: request.announce("ledger removal", output),
    };
    let path = route::ledger_remove(route::ledger_target(&target)?);
    let ledger: Ledger = client.post(&path, &request).await?;
    output.show(&ledger, |out| writeln!(out, "{}", ledger.name))?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let ledgers: Vec<Ledger> = client.get(route::LEDGERS).await?;
    let mut table = Table::listing(client, "NAME\tFIRST\tNEXT\tBYTES\tLEDGER").await?;
    for ledger in &ledgers {
        table.project_row(
            ledger.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                ledger.name, ledger.first, ledger.next, ledger.bytes, ledger.id
            ),
        );
    }
    output.table(&ledgers, table)?;
    Ok(())
}

async fn create(
    client: &Client,
    name: String,
    max_entries: Option<u64>,
    max_bytes: Option<u64>,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let defaults = Limits::default();
    let spec = Spec {
        name: name.parse()?,
        limits: Limits {
            entries: max_entries.unwrap_or(defaults.entries),
            bytes: max_bytes.unwrap_or(defaults.bytes),
        },
    };
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("ledger", output),
        spec,
    };
    let ledger: Ledger = client.post(route::LEDGERS, &request).await?;
    output.show(&ledger, |out| writeln!(out, "{}", ledger.name))?;
    Ok(())
}

// Entries are printed as JSON lines whether or not --json is given.
async fn read(client: &Client, target: &str, mut from: u64, follow: bool) -> Result<()> {
    let base = route::ledger_entries(route::ledger_target(target)?);
    let wait_ms = if follow { millis(FOLLOW_WAIT) } else { 0 };
    loop {
        let page: Page = client
            .get(&format!("{base}?from={from}&wait_ms={wait_ms}"))
            .await?;
        let mut stdout = output::stdout().lock();
        if let Some(snapshot) = &page.snapshot {
            output::json(&mut stdout, snapshot, false)?;
        }

        for entry in &page.entries {
            output::json(&mut stdout, entry, false)?;
        }

        stdout.flush()?;
        from = page.next;
        if !follow && page.next >= page.tail {
            return Ok(());
        }
    }
}

fn json_argument(data: Option<String>) -> Result<serde_json::Value> {
    let text = match data {
        Some(text) => text,
        None => {
            let mut text = String::new();
            io::stdin().lock().read_to_string(&mut text)?;
            text
        }
    };
    serde_json::from_str(&text)
        .map_err(|error| Error::invalid(format!("input is not JSON: {}", error.report())))
}
