use std::{
    io::{self, Read, Write},
    process::ExitCode,
};

use cell::{
    client::Client,
    domain::{IdempotentRequest, LedgerId, RequestId},
    ledger::{
        AppendRequest, Appended, CreateRequest, Ledger, Limits, Page, Snapshot, SnapshotRequest,
        Spec,
    },
};
use clap::Subcommand;

use crate::output;

const FOLLOW_WAIT_MILLIS: u64 = 10_000;

#[derive(Subcommand)]
pub enum Commands {
    Create {
        name: String,

        #[arg(long)]
        max_entries: Option<u64>,

        #[arg(long)]
        max_bytes: Option<u64>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Ls {
        #[arg(long)]
        json: bool,
    },

    Inspect {
        target: String,
    },

    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Append {
        target: String,
        data: Option<String>,

        #[arg(long)]
        expect_next: Option<u64>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Snapshot {
        target: String,
        #[arg(long)]
        index: u64,

        data: Option<String>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Read {
        target: String,
        #[arg(long, default_value_t = 1)]
        from: u64,

        #[arg(long)]
        follow: bool,
    },
}

fn path(target: &str) -> io::Result<String> {
    if target.parse::<LedgerId>().is_err() {
        cell::domain::NAME.validate(target)?;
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
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("ledger request {request_id}");
            let ledger: Ledger = client
                .post("/v1/ledgers", &CreateRequest { request_id, spec })
                .await?;
            if json {
                crate::print_json(&ledger)?;
            } else {
                writeln!(output::stdout(), "{}", ledger.name)?;
            }
        }
        Commands::Ls { json } => {
            let ledgers: Vec<Ledger> = client.get("/v1/ledgers").await?;
            if json {
                crate::print_json(&ledgers)?;
            } else {
                writeln!(output::stdout(), "NAME\tFIRST\tNEXT\tBYTES\tLEDGER")?;
                for ledger in ledgers {
                    writeln!(
                        output::stdout(),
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
            let request_id = request_id.unwrap_or_else(RequestId::new);
            eprintln!("ledger removal request {request_id}");
            let ledger: Ledger = client
                .post(
                    &format!("{}/remove", path(&target)?),
                    &IdempotentRequest { request_id },
                )
                .await?;
            writeln!(output::stdout(), "{}", ledger.name)?;
        }
        Commands::Append {
            target,
            data,
            expect_next,
            request_id,
        } => {
            let request = AppendRequest {
                request_id: request_id.unwrap_or_else(RequestId::new),
                data: json_argument(data)?,
                expected_next: expect_next,
                lease: None,
            };
            request.encoded()?;
            eprintln!("ledger append request {}", request.request_id);
            let appended: Appended = client
                .post(&format!("{}/entries", path(&target)?), &request)
                .await?;
            writeln!(output::stdout(), "{}", appended.index)?;
        }
        Commands::Snapshot {
            target,
            index,
            data,
            request_id,
        } => {
            let request = SnapshotRequest {
                request_id: request_id.unwrap_or_else(RequestId::new),
                index,
                data: json_argument(data)?,
                lease: None,
            };
            request.encoded()?;
            eprintln!("ledger snapshot request {}", request.request_id);
            let snapshot: Snapshot = client
                .post(&format!("{}/snapshot", path(&target)?), &request)
                .await?;
            writeln!(output::stdout(), "{}", snapshot.index)?;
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
                    .get(&format!("{base}?from={from}&wait_ms={wait}"))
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
                    break;
                }
            }
        }
    }
    Ok(ExitCode::SUCCESS)
}
