use std::{process::ExitCode, time::Duration};

use capsid_client::Client;
use capsid_core::millis;
use capsid_error::{Error, Result};
use capsid_model::{
    FaultId, Name, NodeId, Validate as _,
    api::route,
    fault::{CreateRequest, Fault, Kind, Spec, State, Target},
};
use clap::{Args, Subcommand};

use crate::{
    cli::{RequestArgs, parse},
    output::{Output, Table},
};

// A ledger move is done at once; its duration only bounds the record.
const MOVE_TTL: Duration = Duration::from_secs(1);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Refuse calls between two sets of instances, or to the guest API, and cut open ones"
    )]
    Partition {
        #[command(flatten)]
        sides: Sides,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Hold each piece of the calls between two sets of instances, or each call to the guest API"
    )]
    Delay {
        #[command(flatten)]
        sides: Sides,

        #[arg(long, value_parser = parse::duration, help = "How long each piece waits, such as 200ms")]
        by: Duration,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Do some of an instance's writes through the guest API, and answer that they took too long"
    )]
    LostAnswers {
        #[arg(help = "An instance, workload/NAME, or workload/NAME/ORDINAL")]
        instance: Target,

        #[arg(
            long,
            default_value = "1",
            help = "Lose the answer of one in this many writes"
        )]
        one_in: u32,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(about = "Pause a Firecracker instance's VM")]
    Pause {
        #[arg(help = "An instance, or one replica as workload/NAME/ORDINAL")]
        instance: Target,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Kill an instance's attempt without its pre-stop hook; it restarts by its policy"
    )]
    Kill {
        #[arg(help = "An instance, or one replica as workload/NAME/ORDINAL")]
        instance: Target,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(about = "Step a Firecracker instance's clock, and back when the fault ends")]
    Clock {
        #[arg(help = "An instance, or one replica as workload/NAME/ORDINAL")]
        instance: Target,

        #[arg(
            long,
            allow_hyphen_values = true,
            value_parser = offset,
            help = "How far to step it, such as 90s or -1h"
        )]
        by: i64,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(about = "Slow down a volume of a Firecracker instance")]
    DiskSlow {
        #[command(flatten)]
        disk: Disk,

        #[arg(
            long,
            help = "How many reads, writes, and flushes it takes a second, 1 to 10000"
        )]
        per_second: u32,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Fail every read and write of a volume of a Firecracker instance, and then kill its attempt"
    )]
    DiskFail {
        #[command(flatten)]
        disk: Disk,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(about = "Take the free space of a volume of a Firecracker instance")]
    DiskFull {
        #[command(flatten)]
        disk: Disk,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Keep what a Firecracker instance's programs don't sync off its disks, and then kill its attempt"
    )]
    LoseWrites {
        #[arg(help = "An instance, or one replica as workload/NAME/ORDINAL")]
        instance: Target,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Kill a replica's attempt, and start the replica with empty volumes, as after the loss of its worker"
    )]
    LoseVolumes {
        #[arg(
            help = "One replica as workload/NAME/ORDINAL, whose volume claims have `rebuild = true`"
        )]
        instance: Target,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(
        about = "Give a ledger's shard a new generation with another of its replicas sequencing"
    )]
    LedgerMove {
        ledger: Name,

        #[arg(long, default_value_t, help = "The number of the shard")]
        shard: u32,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Stop a shard's sequencer sending to the replica on a worker, or delay it")]
    LedgerReplica {
        ledger: Name,

        #[arg(long, default_value_t, help = "The number of the shard")]
        shard: u32,

        #[arg(
            long,
            help = "The worker of the replica, from `capsid ledger shards --json`"
        )]
        node: NodeId,

        #[arg(long, value_parser = parse::duration, help = "Delay each send by this much instead")]
        by: Option<Duration>,

        #[command(flatten)]
        lasting: Lasting,
    },

    #[command(about = "List the faults")]
    Ls,

    #[command(about = "Show a fault")]
    Inspect { id: FaultId },

    #[command(about = "End a fault before its time")]
    Rm { id: FaultId },
}

#[derive(Args)]
pub(crate) struct Sides {
    #[arg(
        long,
        required = true,
        num_args = 1..,
        help = "One side: an instance, workload/NAME, workload/NAME/ORDINAL, or capsid/api for the guest API"
    )]
    between: Vec<Target>,

    #[arg(long, required = true, num_args = 1.., help = "The other side")]
    and: Vec<Target>,
}

#[derive(Args)]
pub(crate) struct Disk {
    #[arg(help = "An instance, or one replica as workload/NAME/ORDINAL")]
    instance: Target,

    #[arg(
        long,
        value_name = "PATH",
        help = "Where the instance mounts the volume; it can be left out if there is only one"
    )]
    volume: Option<String>,
}

#[derive(Args)]
pub(crate) struct Lasting {
    #[arg(
        long = "for",
        value_parser = parse::duration,
        default_value = "1m",
        help = "How long the fault lasts, at most 1h"
    )]
    duration: Duration,

    #[command(flatten)]
    request: RequestArgs,
}

// A signed duration in milliseconds.
fn offset(value: &str) -> Result<i64> {
    let (sign, magnitude) = match value.strip_prefix('-') {
        Some(rest) => (-1, rest),
        None => (1, value),
    };
    let ms = i64::try_from(millis(parse::duration(magnitude)?))
        .map_err(|error| Error::invalid("the clock offset is too large").with_source(error))?;
    Ok(sign * ms)
}

fn ms(duration: Duration) -> Result<u32> {
    u32::try_from(millis(duration))
        .map_err(|error| Error::invalid("the delay is too long").with_source(error))
}

async fn create(
    client: &Client,
    kind: Kind,
    duration: Duration,
    request: RequestArgs,
    output: Output,
) -> Result<()> {
    let spec = Spec {
        kind,
        duration_ms: millis(duration),
    };
    spec.validate()?;
    let request = CreateRequest {
        request_id: request.announce("fault creation", output),
        spec,
    };
    let fault: Fault = client.post(route::FAULTS, &request).await?;
    output.line(&fault, fault.id)?;
    Ok(())
}

fn state(fault: &Fault) -> &'static str {
    match &fault.state {
        State::Active => "active",
        State::Ended { reason, .. } => reason.as_str(),
    }
}

fn kind(fault: &Fault) -> &'static str {
    match fault.spec.kind {
        Kind::Partition { .. } => "partition",
        Kind::Delay { .. } => "delay",
        Kind::LostAnswers { .. } => "lost-answers",
        Kind::Pause { .. } => "pause",
        Kind::Kill { .. } => "kill",
        Kind::Clock { .. } => "clock",
        Kind::DiskSlow { .. } => "disk-slow",
        Kind::DiskFail { .. } => "disk-fail",
        Kind::DiskFull { .. } => "disk-full",
        Kind::LoseWrites { .. } => "lose-writes",
        Kind::LoseVolumes { .. } => "lose-volumes",
        Kind::LedgerMove { .. } => "ledger-move",
        Kind::LedgerReplica { .. } => "ledger-replica",
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Partition { sides, lasting } => {
            let kind = Kind::Partition {
                between: sides.between,
                and: sides.and,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::Delay { sides, by, lasting } => {
            let kind = Kind::Delay {
                between: sides.between,
                and: sides.and,
                ms: ms(by)?,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::LostAnswers {
            instance,
            one_in,
            lasting,
        } => {
            let kind = Kind::LostAnswers { instance, one_in };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::Pause { instance, lasting } => {
            let kind = Kind::Pause { instance };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::Kill { instance, lasting } => {
            let kind = Kind::Kill { instance };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::Clock {
            instance,
            by,
            lasting,
        } => {
            let kind = Kind::Clock {
                instance,
                offset_ms: by,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::DiskSlow {
            disk,
            per_second,
            lasting,
        } => {
            let kind = Kind::DiskSlow {
                instance: disk.instance,
                volume: disk.volume,
                per_second,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::DiskFail { disk, lasting } => {
            let kind = Kind::DiskFail {
                instance: disk.instance,
                volume: disk.volume,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::DiskFull { disk, lasting } => {
            let kind = Kind::DiskFull {
                instance: disk.instance,
                volume: disk.volume,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::LoseWrites { instance, lasting } => {
            let kind = Kind::LoseWrites { instance };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::LoseVolumes { instance, lasting } => {
            let kind = Kind::LoseVolumes { instance };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::LedgerMove {
            ledger,
            shard,
            request,
        } => {
            let kind = Kind::LedgerMove { ledger, shard };
            create(client, kind, MOVE_TTL, request, output).await?;
        }
        Command::LedgerReplica {
            ledger,
            shard,
            node,
            by,
            lasting,
        } => {
            let kind = Kind::LedgerReplica {
                ledger,
                shard,
                node,
                ms: by.map(ms).transpose()?,
            };
            create(client, kind, lasting.duration, lasting.request, output).await?;
        }
        Command::Ls => {
            let faults: Vec<Fault> = client.get(route::FAULTS).await?;
            let mut table = Table::listing(client, "ID\tKIND\tSTATE\tENDS").await?;
            for fault in &faults {
                table.project_row(
                    fault.project,
                    format_args!(
                        "{}\t{}\t{}\t{}",
                        fault.id,
                        kind(fault),
                        state(fault),
                        fault.ends_at.timestamp()
                    ),
                );
            }

            output.table(&faults, table)?;
        }
        Command::Inspect { id } => {
            let fault: Fault = client.get(&route::fault(id)).await?;
            output.describe(&fault)?;
        }
        Command::Rm { id } => {
            let fault: Fault = client.post_empty(&route::fault_remove(id)).await?;
            output.line(&fault, fault.id)?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
