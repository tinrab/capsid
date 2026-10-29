//! Ordered application ledgers: catalogue, operator appends, and reads.

use std::{
    io::{self, Read, Write},
    process::ExitCode,
};

use cell::{
    client::Client,
    domain::{LedgerId, RequestId},
    ledger::{
        AppendRequest, Appended, CreateRequest, Ledger, Limits, Page, RemoveRequest, Snapshot,
        SnapshotRequest, Spec, validate_name,
    },
};
use clap::Subcommand;

/// Long-poll interval for `read --follow`.
const FOLLOW_WAIT_MILLIS: u64 = 10_000;

#[derive(Subcommand)]
pub enum Commands {
    /// Create an empty ledger.
    Create {
        name: String,
        /// Maximum retained entries.
        #[arg(long)]
        max_entries: Option<u64>,
        /// Maximum retained entry bytes.
        #[arg(long)]
        max_bytes: Option<u64>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// List ledgers and their positions.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Show one ledger.
    Inspect { target: String },
    /// Delete a ledger's entries and release its name.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Append one JSON value, from the argument or stdin.
    Append {
        target: String,
        data: Option<String>,
        /// Append only if the ledger's next index equals this value.
        #[arg(long)]
        expect_next: Option<u64>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Store a snapshot covering entries up to INDEX and delete those entries.
    Snapshot {
        target: String,
        #[arg(long)]
        index: u64,
        /// Snapshot JSON; read from stdin when omitted.
        data: Option<String>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Print entries as JSON lines; a snapshot covering earlier entries comes first.
    Read {
        target: String,
        #[arg(long, default_value_t = 1)]
        from: u64,
        /// Keep waiting for new entries.
        #[arg(long)]
        follow: bool,
    },
}

fn path(target: &str) -> io::Result<String> {
    if target.parse::<LedgerId>().is_err() {
        validate_name(target)?;
    }
    Ok(format!("/v1/ledgers/{target}"))
}

fn json_argument(data: Option<String>) -> io::Result<serde_json::Value> {
    let text = match data {
        Some(text) => text,
        None => {
            let mut text = String::new();
            io::stdin().lock().read_to_string(&mut text)?;
            text
        }
    };
    serde_json::from_str(&text).map_err(|error| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("input is not JSON: {error}"),
        )
    })
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Create {
            name,
            max_entries,
            max_bytes,
            request_id,
            json,
        } => {
            let defaults = Limits::default();
            let spec = Spec {
                name,
                limits: Limits {
                    entries: max_entries.unwrap_or(defaults.entries),
                    bytes: max_bytes.unwrap_or(defaults.bytes),
                },
            };
            spec.validate()?;
            let request_id = request_id.unwrap_or_default();
            eprintln!("ledger request {request_id}");
            let ledger: Ledger = client
                .post("/v1/ledgers", &CreateRequest { request_id, spec })
                .await?;
            if json {
                crate::print_json(&ledger)?;
            } else {
                writeln!(crate::output::stdout(), "{}", ledger.name)?;
            }
        }
        Commands::Ls { json } => {
            let ledgers: Vec<Ledger> = client.get("/v1/ledgers").await?;
            if json {
                crate::print_json(&ledgers)?;
            } else {
                writeln!(crate::output::stdout(), "NAME\tFIRST\tNEXT\tBYTES\tLEDGER")?;
                for ledger in ledgers {
                    writeln!(
                        crate::output::stdout(),
                        "{}\t{}\t{}\t{}\t{}",
                        ledger.name,
                        ledger.first,
                        ledger.next,
                        ledger.bytes,
                        ledger.id
                    )?;
                }
            }
        }
        Commands::Inspect { target } => {
            let ledger: Ledger = client.get(&path(&target)?).await?;
            crate::print_json(&ledger)?;
        }
        Commands::Rm { target, request_id } => {
            let request_id = request_id.unwrap_or_default();
            eprintln!("ledger removal request {request_id}");
            let ledger: Ledger = client
                .post(
                    &format!("{}/remove", path(&target)?),
                    &RemoveRequest { request_id },
                )
                .await?;
            writeln!(crate::output::stdout(), "{}", ledger.name)?;
        }
        Commands::Append {
            target,
            data,
            expect_next,
            request_id,
        } => {
            let request = AppendRequest {
                request_id: request_id.unwrap_or_default(),
                data: json_argument(data)?,
                expected_next: expect_next,
                lease: None,
            };
            request.encoded()?;
            eprintln!("ledger append request {}", request.request_id);
            let appended: Appended = client
                .post(&format!("{}/entries", path(&target)?), &request)
                .await?;
            writeln!(crate::output::stdout(), "{}", appended.index)?;
        }
        Commands::Snapshot {
            target,
            index,
            data,
            request_id,
        } => {
            let request = SnapshotRequest {
                request_id: request_id.unwrap_or_default(),
                index,
                data: json_argument(data)?,
                lease: None,
            };
            request.encoded()?;
            eprintln!("ledger snapshot request {}", request.request_id);
            let snapshot: Snapshot = client
                .post(&format!("{}/snapshot", path(&target)?), &request)
                .await?;
            writeln!(crate::output::stdout(), "{}", snapshot.index)?;
        }
        Commands::Read {
            target,
            mut from,
            follow,
        } => {
            let base = format!("{}/entries", path(&target)?);
            loop {
                let wait = if follow { FOLLOW_WAIT_MILLIS } else { 0 };
                let page: Page = client
                    .get(&format!("{base}?from={from}&wait_millis={wait}"))
                    .await?;
                let mut stdout = crate::output::stdout().lock();
                if let Some(snapshot) = &page.snapshot {
                    crate::output::json(&mut stdout, snapshot, false)?;
                }
                for entry in &page.entries {
                    crate::output::json(&mut stdout, entry, false)?;
                }
                stdout.flush()?;
                from = page.next;
                if !follow && page.next >= page.tail {
                    break;
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}
