use std::{
    future::Future,
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
    str,
    time::{Duration, Instant},
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use capsid_client::{Client, Query};
use capsid_core::{Category, len_u64, units::KIB};
use capsid_error::{Error, Result};
use capsid_model::{
    IdempotentRequest, Name, RequestId, Validate,
    api::route,
    ledger::{
        Appended, Claimed, CreateRequest, EntryHeader, ForkRequest, Ledger, LedgerStatus,
        MAX_ENTRY_KIB, MAX_WAIT_MS, PageHeader, SetRequest, Shard, ShardState, ShardStatus,
        SnapshotRef, Spec, Tail, Target, Trimmed, Writer, check_claim_data,
    },
    project::parse_mib,
};
use capsid_protocol::entries;
use clap::{Args, Subcommand};
use serde::{Serialize, de::DeserializeOwned};
use tokio::{io as async_io, time};

use crate::{
    cli::{ConfirmArgs, RequestArgs, TargetArgs},
    download,
    output::{self, Output, Table, or_dash},
};

// How long a request that found its shard busy, such as while its sequencer
// moves, is sent again, a write under the same request ID.
const RETRY_TIMEOUT: Duration = Duration::from_secs(30);

const RETRY_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Create a ledger")]
    Create {
        name: Name,

        #[arg(
            long,
            help = "The shards it starts with, each a log of its own; 1 when unset"
        )]
        shards: Option<u32>,

        #[arg(long, help = "The most shards it may have at a time, 256 when unset")]
        max_shards: Option<u32>,

        #[arg(
            long,
            value_parser = parse_mib,
            help = "What each shard may store, snapshots included, such as 1GiB"
        )]
        max_size: Option<u64>,

        #[arg(
            long,
            value_parser = parse_mib,
            help = "What each shard keeps, of the entries that a trim would drop, for readers that are behind; a quarter of --max-size when unset"
        )]
        hold: Option<u64>,

        #[arg(
            long,
            help = "A worker label key whose values the replicas of a shard spread over"
        )]
        spread: Option<String>,

        #[arg(
            long,
            help = "The snapshots each shard keeps, 1 to 16, with the entries since the oldest of them; 1 when unset"
        )]
        keep_snapshots: Option<u16>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the ledgers")]
    Ls,

    #[command(about = "Show a ledger with its limits")]
    Inspect(TargetArgs),

    #[command(about = "List a ledger's shards, each with its claim's epoch and its workers")]
    Shards { target: Target },

    #[command(about = "Remove a ledger with its entries and snapshots, which needs --yes")]
    Rm {
        target: Target,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Change the limits of a ledger's shards")]
    Set {
        target: Target,

        #[arg(long, help = "The most shards it may have at a time")]
        max_shards: Option<u32>,

        #[arg(
            long,
            value_parser = parse_mib,
            help = "What each shard may store, snapshots included, such as 1GiB"
        )]
        max_size: Option<u64>,

        #[arg(
            long,
            value_parser = parse_mib,
            help = "What each shard keeps, of the entries that a trim would drop, for readers that are behind; a quarter of --max-size when unset"
        )]
        hold: Option<u64>,

        #[arg(
            long,
            help = "The snapshots each shard keeps, 1 to 16, with the entries since the oldest of them"
        )]
        keep_snapshots: Option<u16>,
    },

    #[command(
        about = "Continue a stopped shard without the acknowledged entries that are missing, which needs --yes"
    )]
    Reopen {
        #[command(flatten)]
        shard: ShardArgs,

        #[command(flatten)]
        confirm: ConfirmArgs,
    },

    #[command(
        about = "Append the data, or standard input, as one entry; with --lines, each line as an entry, one after another"
    )]
    Append {
        #[command(flatten)]
        shard: ShardArgs,

        data: Option<String>,

        #[arg(
            long,
            conflicts_with_all = ["expect_next", "request_id"],
            help = "Append each line as an entry of its own"
        )]
        lines: bool,

        #[arg(long, help = "Append only if the entry gets this index")]
        expect_next: Option<u64>,

        #[arg(long, help = "The epoch of your claim, if you hold one")]
        epoch: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Print each entry's data on a line, or with --json its header too")]
    Read {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, default_value_t = 1, help = "The index to start at")]
        from: u64,

        #[arg(long, help = "The most entries to print")]
        limit: Option<usize>,

        #[arg(short = 'f', long, help = "Keep printing entries as they are written")]
        follow: bool,
    },

    #[command(about = "Show where a shard ends and who holds its claim")]
    Tail(ShardArgs),

    #[command(
        about = "Become a shard's only writer, at the next epoch; a shard that was claimed once takes writes only under a claim"
    )]
    Claim {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, help = "Claim only if the next entry gets this index")]
        expect_next: Option<u64>,

        #[arg(
            long,
            help = "What the claim's holder says of itself, such as its address, at most 1 KiB"
        )]
        data: Option<String>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Give up the claim; until the next claim the shard takes no writes")]
    Release {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, help = "The epoch of your claim")]
        epoch: u64,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Drop the entries through an index that a snapshot holds")]
    Trim {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, help = "The last index to drop")]
        through: u64,

        #[arg(long, help = "The epoch of your claim, if you hold one")]
        epoch: Option<u64>,
    },

    #[command(
        about = "Make a new ledger with what each shard of a ledger holds, at the same indexes, and release the claims that it copied, so the first writer claims it"
    )]
    Fork {
        source: Target,

        name: Name,

        #[arg(
            long,
            help = "The last index the new ledger takes, of a ledger with one shard; its tail when unset"
        )]
        at: Option<u64>,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        subcommand,
        about = "Snapshots, which let a shard drop the entries before them"
    )]
    Snapshot(SnapshotCommand),
}

// A ledger and the number of one of its shards.
#[derive(Args)]
pub(crate) struct ShardArgs {
    target: Target,

    #[arg(
        long,
        default_value_t,
        help = "The number of the shard, from `capsid ledger shards`"
    )]
    shard: u32,
}

impl ShardArgs {
    // The request to `path` for this shard.
    fn query(&self, path: impl Fn(&Target) -> String) -> Query {
        Query::new(path(&self.target)).with("shard", self.shard)
    }
}

#[derive(Subcommand)]
pub(crate) enum SnapshotCommand {
    #[command(about = "Store a file as the snapshot at an index")]
    Put {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, help = "The last index the snapshot covers")]
        index: u64,

        file: PathBuf,

        #[arg(long, help = "The epoch of your claim, if you hold one")]
        epoch: Option<u64>,

        #[arg(
            long,
            help = "The file is a JSON list of bucket objects, each with its bucket, key, and etag, which the shard keeps from being overwritten or deleted while it keeps the snapshot"
        )]
        objects: bool,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "List the snapshots a shard keeps, oldest first")]
    Ls(ShardArgs),

    #[command(
        about = "Write the latest snapshot, or the one at --index, to a file or standard output"
    )]
    Get {
        #[command(flatten)]
        shard: ShardArgs,

        #[arg(long, help = "The snapshot at this index; the latest by default")]
        index: Option<u64>,

        #[arg(long, short, help = "The file to write; standard output without it")]
        output: Option<PathBuf>,
    },
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Create {
            name,
            shards,
            max_shards,
            max_size,
            hold,
            spread,
            keep_snapshots,
            request,
        } => {
            let spec = Spec {
                name,
                shards,
                max_shards,
                max_mib: max_size.map(u32::try_from).transpose()?,
                hold_mib: hold.map(u32::try_from).transpose()?,
                spread,
                keep_snapshots,
            };
            spec.validate()?;
            let request = CreateRequest {
                request_id: request.announce("ledger creation", output),
                spec,
            };
            let ledger: Ledger = client.post(route::LEDGERS, &request).await?;
            output.line(&ledger, &ledger.name)?;
        }
        Command::Ls => list(client, output).await?,
        Command::Inspect(args) => {
            let ledger: LedgerStatus = client.get(&route::ledger(&args.target)).await?;
            output.describe(&ledger)?;
        }
        Command::Shards { target } => list_shards(client, &target, output).await?,
        Command::Rm {
            target,
            confirm,
            request,
        } => {
            confirm.require("the ledger with its entries and snapshots")?;
            let request = IdempotentRequest {
                request_id: request.announce("ledger removal", output),
            };
            let ledger: Ledger = client
                .post(&route::ledger_remove(&target), &request)
                .await?;
            output.line(&ledger, &ledger.name)?;
        }
        Command::Set {
            target,
            max_shards,
            max_size,
            hold,
            keep_snapshots,
        } => {
            let change = SetRequest {
                max_shards,
                max_mib: max_size.map(u32::try_from).transpose()?,
                hold_mib: hold.map(u32::try_from).transpose()?,
                keep_snapshots,
            };
            change.validate()?;
            let ledger: Ledger = client.post(&route::ledger_set(&target), &change).await?;
            output.line(&ledger, &ledger.name)?;
        }
        Command::Reopen { shard, confirm } => {
            confirm.require("the shard without the entries that are missing")?;
            let path = shard
                .query(|target| route::ledger_reopen(target))
                .into_path();
            let shard: Shard = client.post_empty(&path).await?;
            output.line(&shard, shard.label())?;
        }
        Command::Append {
            shard,
            data,
            lines,
            expect_next,
            epoch,
            request,
        } => {
            let path = shard
                .query(|target| route::ledger_entries(target))
                .with_some("expect_next", expect_next)
                .with_some("epoch", epoch)
                .into_path();
            let input = input(data)?;
            if lines {
                for line in input
                    .split(|byte| *byte == b'\n')
                    .filter(|line| !line.is_empty())
                {
                    let line = line.to_vec();
                    append(client, &path, RequestId::new(), line, output).await?;
                }
            } else {
                let id = request.announce("ledger append", output);
                append(client, &path, id, input, output).await?;
            }
        }
        Command::Read {
            shard,
            from,
            limit,
            follow,
        } => read(client, &shard, from, limit, follow, output).await?,
        Command::Tail(shard) => {
            let path = shard.query(|target| route::ledger_tail(target)).into_path();
            let tail: Tail = retried(|| client.get(&path)).await?;
            output.describe(&tail)?;
        }
        Command::Claim {
            shard,
            expect_next,
            data,
            request,
        } => {
            let data = data.unwrap_or_default();
            check_claim_data(&data)?;
            let path = shard
                .query(|target| route::ledger_claim(target))
                .with_some("expect_next", expect_next)
                .into_path();
            let id = request.announce("ledger claim", output);
            let claimed: Claimed = write(client, &path, id, data.into_bytes()).await?;
            output.line(&claimed, format_args!("epoch {}", claimed.epoch))?;
        }
        Command::Release {
            shard,
            epoch,
            request,
        } => {
            let path = shard
                .query(|target| route::ledger_release(target))
                .with("epoch", epoch)
                .into_path();
            let id = request.announce("ledger release", output);
            let released: Claimed = write(client, &path, id, Vec::new()).await?;
            output.line(&released, format_args!("epoch {}", released.epoch))?;
        }
        Command::Trim {
            shard,
            through,
            epoch,
        } => {
            let path = shard
                .query(|target| route::ledger_trim(target))
                .with("through", through)
                .with_some("epoch", epoch)
                .into_path();
            let trimmed: Trimmed = retried(|| client.post_empty(&path)).await?;
            output.line(&trimmed, format_args!("first {}", trimmed.first))?;
        }
        Command::Fork {
            source,
            name,
            at,
            request,
        } => {
            let request = ForkRequest {
                request_id: request.announce("ledger fork", output),
                name,
                at,
            };
            let ledger: Ledger = client.post(&route::ledger_fork(&source), &request).await?;
            output.line(&ledger, &ledger.name)?;
        }
        Command::Snapshot(command) => snapshot(client, command, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn list(client: &Client, output: Output) -> Result<()> {
    let ledgers: Vec<LedgerStatus> = client.get(route::LEDGERS).await?;
    let mut table = Table::listing(client, "NAME\tSHARDS\tWAITING\tBYTES\tID").await?;
    for status in &ledgers {
        table.project_row(
            status.ledger.project,
            format_args!(
                "{}\t{}\t{}\t{}\t{}",
                status.ledger.name,
                status.shards,
                status.waiting,
                status.stored_bytes,
                status.ledger.id
            ),
        );
    }

    output.table(&ledgers, table)?;
    Ok(())
}

// Why a shard takes no calls, if it takes none.
fn standing(shard: &Shard) -> &str {
    if shard.state != ShardState::Active {
        shard.state.as_str()
    } else if shard.stopped.is_some() {
        "stopped"
    } else if shard.restoring {
        "restoring"
    } else if shard.sequencer.is_none() || shard.recovering.is_some() {
        "waiting"
    } else if shard.ended.is_some() {
        "ended"
    } else if !shard.is_open() {
        "unopened"
    } else {
        "active"
    }
}

fn holder(shard: &Shard) -> String {
    match shard.holder.as_ref().map(|holder| holder.writer) {
        Some(Writer::Attempt { instance, .. }) => instance.to_string(),
        Some(Writer::Operator) => "operator".to_owned(),
        None => "-".to_owned(),
    }
}

async fn list_shards(client: &Client, target: &Target, output: Output) -> Result<()> {
    let mut shards: Vec<ShardStatus> = Vec::new();
    loop {
        let path = Query::new(route::ledger_shards(target))
            .with_some("after", shards.last().map(|status| status.shard.number))
            .into_path();
        let page: Vec<ShardStatus> = client.get(&path).await?;
        if page.is_empty() {
            break;
        }

        shards.extend(page);
    }

    let mut table = Table::new("SHARD\tSTATE\tHOLDER\tEPOCH\tNEXT\tBYTES\tSEQUENCER\tNOTE");
    for ShardStatus {
        shard, position, ..
    } in &shards
    {
        table.row(format_args!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            shard.number,
            standing(shard),
            holder(shard),
            shard.epoch,
            position.map_or(1, |position| position.next),
            position.map_or(0, |position| position.stored_bytes),
            or_dash(shard.sequencer),
            or_dash(shard.note.as_ref())
        ));
    }

    output.table(&shards, table)?;
    Ok(())
}

// Sends again what found the shard busy or timed out, under the same request
// ID, so the shard applies it once.
async fn retried<T, F>(mut send: impl FnMut() -> F) -> Result<T>
where
    F: Future<Output = capsid_client::Result<T>>,
{
    let deadline = Instant::now() + RETRY_TIMEOUT;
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
    body: Vec<u8>,
) -> Result<T> {
    retried(|| client.ledger_write(path, request, body.clone())).await
}

async fn append(
    client: &Client,
    path: &str,
    request: RequestId,
    entry: Vec<u8>,
    output: Output,
) -> Result<()> {
    if len_u64(entry.len()) > u64::from(MAX_ENTRY_KIB) * KIB {
        return Err(Error::invalid(format!(
            "an entry holds at most {MAX_ENTRY_KIB} KiB"
        )));
    }

    let appended: Appended = write(client, path, request, entry).await?;
    Ok(output.line(&appended, appended.index)?)
}

fn input(data: Option<String>) -> Result<Vec<u8>> {
    if let Some(data) = data {
        return Ok(data.into_bytes());
    }

    let mut bytes = Vec::new();
    io::stdin().lock().read_to_end(&mut bytes)?;
    Ok(bytes)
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
    trimmed: &'a SnapshotRef,
}

async fn read(
    client: &Client,
    shard: &ShardArgs,
    mut from: u64,
    limit: Option<usize>,
    follow: bool,
    output: Output,
) -> Result<()> {
    let wait_ms = if follow { MAX_WAIT_MS } else { 0 };
    loop {
        let path = shard
            .query(|target| route::ledger_entries(target))
            .with("from", from)
            .with("wait_ms", wait_ms)
            .with_some("limit", limit)
            .into_path();
        let bytes = retried(|| client.get_bytes(&path)).await?;
        let (header, frames): (PageHeader, _) = entries::decode_message(&bytes)?;
        let mut stdout = output::stdout().lock();
        if let Some(snapshot) = &header.trimmed {
            if output.json {
                output::json(&mut stdout, &Skipped { trimmed: snapshot }, false)?;
            } else {
                output.progress(format_args!(
                    "entries through {0} were trimmed into a snapshot; `capsid ledger snapshot get --index {0}` fetches it",
                    snapshot.index
                ));
            }

            stdout.flush()?;
            from = snapshot.index + 1;
            continue;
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

async fn snapshot(client: &Client, command: SnapshotCommand, output: Output) -> Result<()> {
    match command {
        SnapshotCommand::Put {
            shard,
            index,
            file,
            epoch,
            objects,
            request,
        } => {
            let path = shard
                .query(|target| route::ledger_snapshot(target, index))
                .with_some("epoch", epoch)
                .into_path();
            let id = request.announce("ledger snapshot", output);
            let snapshot =
                retried(|| client.ledger_put_snapshot(&path, id, &file, objects)).await?;
            output.line(
                &snapshot,
                format_args!("{}\t{}", snapshot.index, snapshot.digest),
            )?;
        }
        SnapshotCommand::Ls(shard) => {
            let path = shard
                .query(|target| route::ledger_snapshots(target))
                .into_path();
            let snapshots: Vec<SnapshotRef> = retried(|| client.get(&path)).await?;
            let mut table = Table::new("INDEX\tBYTES\tEPOCH\tOBJECTS\tDIGEST");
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
            shard,
            index,
            output: destination,
        } => {
            let index = index.map_or_else(|| "latest".to_owned(), |index| index.to_string());
            let path = shard
                .query(|target| route::ledger_snapshot(target, &index))
                .into_path();
            let snapshot = match &destination {
                Some(file) => {
                    download::into_file(file, async |sink| {
                        Ok(client.ledger_get_snapshot(&path, sink).await?)
                    })
                    .await?
                }
                None => {
                    client
                        .ledger_get_snapshot(&path, &mut async_io::stdout())
                        .await?
                }
            };
            if destination.is_some() {
                output.line(
                    &snapshot,
                    format_args!(
                        "snapshot at {}: {} bytes, {}",
                        snapshot.index, snapshot.size_bytes, snapshot.digest
                    ),
                )?;
            }
        }
    }
    Ok(())
}
