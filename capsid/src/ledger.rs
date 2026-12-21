use std::{
    fmt::Write as _,
    future::Future,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    str,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_client::{Client, LedgerSnapshot};
use capsid_core::{Category, len_u64, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, RequestId, Validate,
    api::route,
    ledger::{
        Appended, Claimed, CreateRequest, EntryHeader, ForkRequest, Ledger, MAX_BATCH_ENTRIES,
        MAX_BATCH_KIB, MAX_WAIT_MS, PageHeader, SnapshotRef, Spec, Tail, Target, Trimmed,
    },
    project::parse_mib,
};
use capsid_protocol::entries;
use clap::Subcommand;
use serde::{Serialize, de::DeserializeOwned};
use tokio::{
    fs::{self, File},
    io as async_io, time,
};

use crate::{
    cli::{RequestArgs, TargetArgs},
    output::{self, Output, Table},
};

// How long a request that found its ledger busy, such as while its sequencer
// moves, is sent again, a write under the same request ID.
const RETRY_FOR: Duration = Duration::from_secs(30);

const RETRY_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Subcommand)]
pub(crate) enum Command {
    Create {
        name: String,

        #[arg(
            long,
            value_parser = parse_mib,
            help = "What the ledger may store, snapshots included, such as 1GiB"
        )]
        max_size: Option<u64>,

        #[arg(
            long,
            help = "A worker label key whose values the replicas spread over"
        )]
        spread: Option<String>,

        #[arg(
            long,
            help = "The snapshots the ledger keeps, 1 to 16, with the entries since the oldest of them; 1 when unset"
        )]
        keep_snapshots: Option<u16>,

        #[command(flatten)]
        request: RequestArgs,
    },

    Ls,

    Inspect(TargetArgs),

    Rm {
        target: Target,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Append the data, or standard input, as one entry; with --lines, each line as an entry of one batch"
    )]
    Append {
        target: Target,

        data: Option<String>,

        #[arg(long)]
        lines: bool,

        #[arg(long)]
        expect_next: Option<u64>,

        #[arg(long)]
        epoch: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Print each entry's data on a line, or with --json its header too")]
    Read {
        target: Target,

        #[arg(long, default_value_t = 1)]
        from: u64,

        #[arg(long)]
        limit: Option<usize>,

        #[arg(long)]
        follow: bool,
    },

    #[command(about = "Show where the ledger ends and who holds its claim")]
    Tail {
        target: Target,

        #[arg(long)]
        linearizable: bool,
    },

    #[command(about = "Become the only writer, at the next epoch")]
    Claim {
        target: Target,

        #[arg(long)]
        expect_next: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Give up the claim; until the next claim the ledger takes no writes")]
    Release {
        target: Target,

        #[arg(long)]
        epoch: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Drop the entries through an index that a snapshot holds")]
    Trim {
        target: Target,

        #[arg(long)]
        through: u64,

        #[arg(long)]
        epoch: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Make a new ledger with what a ledger held through an index, its tail by default, at the same indexes, then a release, so its first writer claims it"
    )]
    Fork {
        source: Target,

        name: String,

        #[arg(long)]
        at: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(subcommand)]
    Snapshot(SnapshotCommand),
}

#[derive(Subcommand)]
pub(crate) enum SnapshotCommand {
    #[command(about = "Store a file as the snapshot at an index")]
    Put {
        target: Target,

        #[arg(long)]
        index: u64,

        file: PathBuf,

        #[arg(long)]
        epoch: Option<u64>,

        #[arg(
            long,
            help = "The file is a JSON list of bucket objects, each with its bucket, key, and etag, which the ledger keeps from being overwritten or deleted while it keeps the snapshot"
        )]
        objects: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the snapshots the ledger keeps, oldest first")]
    Ls { target: Target },

    #[command(
        about = "Write the latest snapshot, or the one at --index, to a file or standard output"
    )]
    Get {
        target: Target,

        #[arg(long)]
        index: Option<u64>,

        #[arg(long, short)]
        output: Option<PathBuf>,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            max_size,
            spread,
            keep_snapshots,
            request,
        } => {
            create(
                client,
                Spec {
                    name: name.parse()?,
                    max_mib: max_size.map(u32::try_from).transpose()?,
                    spread,
                    keep_snapshots,
                },
                request,
                output,
            )
            .await?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let ledger: Ledger = client.get(&route::ledger(&args.target)).await?;
            output.describe(&ledger)?;
        }
        Command::Rm { target, request } => remove(client, &target, request, output).await?,
        Command::Append {
            target,
            data,
            lines,
            expect_next,
            epoch,
            request,
        } => {
            let batch = batch(input(data)?, lines)?;
            let path = with_query(
                &route::ledger_entries(&target),
                &[("expect_next", expect_next), ("epoch", epoch)],
            );
            let id = request.announce("ledger append", output);
            let appended: Appended = write(client, &path, id, &batch).await?;
            output.show(&appended, |out| {
                writeln!(out, "{}..{}", appended.start, appended.end)
            })?;
        }
        Command::Read {
            target,
            from,
            limit,
            follow,
        } => read(client, &target, from, limit, follow, output).await?,
        Command::Tail {
            target,
            linearizable,
        } => {
            let path = format!(
                "{}?linearizable={linearizable}",
                route::ledger_tail(&target)
            );
            let tail: Tail = client.get(&path).await?;
            output.describe(&tail)?;
        }
        Command::Claim {
            target,
            expect_next,
            request,
        } => {
            let path = with_query(
                &route::ledger_claim(&target),
                &[("expect_next", expect_next)],
            );
            let id = request.announce("ledger claim", output);
            let claimed: Claimed = write(client, &path, id, &[]).await?;
            output.show(&claimed, |out| writeln!(out, "epoch {}", claimed.epoch))?;
        }
        Command::Release {
            target,
            epoch,
            request,
        } => {
            let path = with_query(&route::ledger_release(&target), &[("epoch", Some(epoch))]);
            let id = request.announce("ledger release", output);
            let released: Claimed = write(client, &path, id, &[]).await?;
            output.show(&released, |out| writeln!(out, "epoch {}", released.epoch))?;
        }
        Command::Trim {
            target,
            through,
            epoch,
            request,
        } => {
            let path = with_query(
                &route::ledger_trim(&target),
                &[("through", Some(through)), ("epoch", epoch)],
            );
            let id = request.announce("ledger trim", output);
            let trimmed: Trimmed = write(client, &path, id, &[]).await?;
            output.show(&trimmed, |out| writeln!(out, "first {}", trimmed.first))?;
        }
        Command::Fork {
            source,
            name,
            at,
            request,
        } => {
            let request = ForkRequest {
                request_id: request.announce("ledger fork", output),
                name: name.parse()?,
                at,
            };
            let ledger: Ledger = client.post(&route::ledger_fork(&source), &request).await?;
            output.show(&ledger, |out| writeln!(out, "{}", ledger.name))?;
        }
        Command::Snapshot(command) => snapshot(client, command, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn create(client: &Client, spec: Spec, request: RequestArgs, output: Output) -> Result<()> {
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("ledger", output),
        spec,
    };
    let ledger: Ledger = client.post(route::LEDGERS, &request).await?;
    output.show(&ledger, |out| writeln!(out, "{}", ledger.name))?;
    Ok(())
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let ledgers: Vec<Ledger> = client.get(route::LEDGERS).await?;
    let mut table = Table::listing(client, "NAME\tNEXT\tSTORED\tSEQUENCER\tLEDGER").await?;
    for ledger in &ledgers {
        let next = ledger.reported.as_ref().map_or(1, |reported| reported.next);
        let sequencer = ledger
            .sequencer
            .map_or_else(|| "-".to_owned(), |node| node.to_string());
        table.project_row(
            ledger.project,
            format_args!(
                "{}\t{next}\t{}\t{sequencer}\t{}",
                ledger.name,
                ledger.stored_bytes(),
                ledger.id
            ),
        );
    }

    output.table(&ledgers, table)?;
    Ok(())
}

async fn remove(
    client: &Client,
    target: &Target,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let request = IdempotentRequest {
        request_id: request.announce("ledger removal", output),
    };
    let ledger: Ledger = client.post(&route::ledger_remove(target), &request).await?;
    output.show(&ledger, |out| writeln!(out, "{}", ledger.name))?;
    Ok(())
}

fn with_query(path: &str, parameters: &[(&str, Option<u64>)]) -> String {
    let query: Vec<String> = parameters
        .iter()
        .filter_map(|(name, value)| value.map(|value| format!("{name}={value}")))
        .collect();
    if query.is_empty() {
        path.to_owned()
    } else {
        format!("{path}?{}", query.join("&"))
    }
}

// Sends again what found the ledger busy or timed out, under the same
// request ID, so the ledger applies it once.
async fn retried<T, F>(mut send: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = capsid_client::Result<T>>,
{
    let deadline = Instant::now() + RETRY_FOR;
    loop {
        match send().await {
            Err(error)
                if matches!(error.category(), Category::Busy | Category::TimedOut)
                    && Instant::now() < deadline =>
            {
                time::sleep(RETRY_INTERVAL).await;
            }
            result => return Ok(result?),
        }
    }
}

async fn write<T: DeserializeOwned>(
    client: &Client,
    path: &str,
    request: RequestId,
    batch: &[Vec<u8>],
) -> Result<T> {
    let reply = retried(|| client.ledger_write(path, request, batch)).await?;
    Ok(serde_json::from_slice(&reply)?)
}

fn input(data: Option<String>) -> Result<Vec<u8>> {
    if let Some(data) = data {
        return Ok(data.into_bytes());
    }

    let mut bytes = Vec::new();
    io::stdin().lock().read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn batch(input: Vec<u8>, lines: bool) -> Result<Vec<Vec<u8>>> {
    if !lines {
        return Ok(vec![input]);
    }

    let batch: Vec<Vec<u8>> = input
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    if batch.is_empty() {
        return Err(Error::invalid("the input has no lines to append"));
    }

    if batch.len() > MAX_BATCH_ENTRIES {
        return Err(Error::invalid(format!(
            "an append holds at most {MAX_BATCH_ENTRIES} entries; split the input"
        )));
    }

    let max_bytes = u64::from(MAX_BATCH_KIB) * KIB;
    if batch.iter().map(|entry| len_u64(entry.len())).sum::<u64>() > max_bytes {
        return Err(Error::invalid(format!(
            "an append holds at most {MAX_BATCH_KIB} KiB; split the input"
        )));
    }
    Ok(batch)
}

// An entry as `read --json` prints it: its data as text when it is UTF-8.
#[derive(Serialize)]
struct Printed<'a> {
    #[serde(flatten)]
    header: &'a EntryHeader,

    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a str>,

    #[serde(skip_serializing_if = "Option::is_none")]
    data_base64: Option<String>,
}

#[derive(Serialize)]
struct Skipped<'a> {
    snapshot: &'a SnapshotRef,
}

async fn read(
    client: &Client,
    target: &Target,
    mut from: u64,
    limit: Option<usize>,
    follow: bool,
    output: Output,
) -> Result<()> {
    let base = route::ledger_entries(target);
    let wait_ms = if follow { MAX_WAIT_MS } else { 0 };
    loop {
        let mut path = format!("{base}?from={from}&wait_ms={wait_ms}");
        if let Some(limit) = limit {
            let _ = write!(path, "&limit={limit}");
        }

        let bytes = retried(|| client.get_bytes(&path)).await?;
        let (header, frames): (PageHeader, _) = entries::decode_message(&bytes)?;
        let mut stdout = output::stdout().lock();
        if let Some(snapshot) = &header.snapshot {
            if output.json {
                output::json(&mut stdout, &Skipped { snapshot }, false)?;
            } else {
                output.progress(format_args!(
                    "entries through {0} were trimmed into a snapshot; `capsid ledger snapshot get --index {0}` fetches it",
                    snapshot.index
                ));
            }
        }

        for (entry, data) in header.entries.iter().zip(frames) {
            if output.json {
                let text = str::from_utf8(&data).ok();
                let printed = Printed {
                    header: entry,
                    data: text,
                    data_base64: text.is_none().then(|| STANDARD.encode(&data)),
                };
                output::json(&mut stdout, &printed, false)?;
            } else {
                stdout.write_all(&data)?;
                writeln!(stdout)?;
            }
        }

        stdout.flush()?;
        from = header.next;
        if !follow && (header.next >= header.tail || limit.is_some()) {
            return Ok(());
        }
    }
}

// Writes a snapshot to `file` through a partial file beside it, so a failed
// download leaves what was there.
async fn download(client: &Client, path: &str, file: &Path) -> Result<LedgerSnapshot> {
    let partial = PathBuf::from(format!("{}.partial", file.display()));
    let written = async {
        let mut writer = File::create(&partial).await?;
        let snapshot = client.ledger_get_snapshot(path, &mut writer).await?;
        writer.sync_all().await?;
        Ok::<_, Error>(snapshot)
    }
    .await;
    match written {
        Ok(snapshot) => {
            fs::rename(&partial, file).await?;
            Ok(snapshot)
        }
        Err(error) => {
            let _ = fs::remove_file(&partial).await;
            Err(error)
        }
    }
}

async fn snapshot(client: &Client, command: SnapshotCommand, output: Output) -> Result<()> {
    match command {
        SnapshotCommand::Put {
            target,
            index,
            file,
            epoch,
            objects,
            request,
        } => {
            let path = with_query(
                &route::ledger_snapshot(&target, index.to_string()),
                &[("epoch", epoch)],
            );
            let id = request.announce("ledger snapshot", output);
            let snapshot =
                retried(|| client.ledger_put_snapshot(&path, id, &file, objects)).await?;
            output.show(&snapshot, |out| {
                writeln!(out, "{} {}", snapshot.index, snapshot.digest)
            })?;
        }
        SnapshotCommand::Ls { target } => {
            let path = route::ledger_snapshots(&target);
            let snapshots: Vec<SnapshotRef> = retried(|| client.get(&path)).await?;
            let mut table = Table::new("INDEX\tSIZE\tEPOCH\tOBJECTS\tDIGEST");
            for snapshot in &snapshots {
                table.row(format_args!(
                    "{}\t{}\t{}\t{}\t{}",
                    snapshot.index,
                    snapshot.size_bytes,
                    snapshot.epoch,
                    if snapshot.objects { "yes" } else { "no" },
                    snapshot.digest
                ));
            }

            output.table(&snapshots, table)?;
        }
        SnapshotCommand::Get {
            target,
            index,
            output: destination,
        } => {
            let index = index.map_or_else(|| "latest".to_owned(), |index| index.to_string());
            let path = route::ledger_snapshot(&target, &index);
            let snapshot = match &destination {
                Some(file) => download(client, &path, file).await?,
                None => {
                    client
                        .ledger_get_snapshot(&path, &mut async_io::stdout())
                        .await?
                }
            };
            if destination.is_some() {
                output.progress(format_args!(
                    "snapshot at {}: {} bytes, {}",
                    snapshot.index, snapshot.size_bytes, snapshot.digest
                ));
            }
        }
    }
    Ok(())
}
