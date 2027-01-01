use std::{
    fs::Permissions,
    io::{self, Write as _},
    net::SocketAddr,
    num::{NonZeroU8, NonZeroU16},
    os::unix::fs::PermissionsExt as _,
    path::PathBuf,
    process::ExitCode,
    thread,
};

use capsid_core::diagnostic;
use capsid_error::{Error, Result};
use capsid_model::Name;
use capsid_sim::{Options, Program, Stage};
use clap::Args;
use serde::Serialize;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{
    mcp::remote,
    output::{self, Output},
};

pub(crate) const HANDOVER_MS: u64 = 10_000;

#[derive(Args)]
pub(crate) struct SimArgs {
    #[arg(
        long,
        help = "An empty directory for the state and the sockets; a temporary one unless set"
    )]
    dir: Option<PathBuf>,

    #[arg(
        long,
        default_value = "app",
        help = "The name of the service, whose replicas are `NAME-0`, `NAME-1`, and so on"
    )]
    name: Name,

    #[arg(long, default_value = "1", help = "How many replicas the service has")]
    replicas: NonZeroU16,

    #[arg(
        long,
        help = "A ledger that every replica may append to; repeat for several"
    )]
    ledger: Vec<Name>,

    #[arg(
        long,
        help = "A bucket that every replica may read and write; repeat for several"
    )]
    bucket: Vec<Name>,

    #[arg(long, default_value = "3", help = "How many workers to simulate")]
    workers: NonZeroU8,

    #[arg(
        long,
        default_value_t = HANDOVER_MS,
        help = "How long a replica that is to stop may take to hand over, in milliseconds"
    )]
    handover_ms: u64,

    #[arg(
        long,
        help = "End once standard input closes, as it does when the program that started it ends"
    )]
    watch_stdin: bool,

    #[arg(
        long,
        requires = "program",
        help = "The port that every replica listens at; they reach each other as `NAME:PORT`, `0.NAME:PORT`, and `holder.NAME:PORT` for the holder of the first ledger"
    )]
    port: Option<NonZeroU16>,

    #[arg(
        long,
        value_name = "PATH",
        requires = "program",
        help = "The absolute path of a directory of this machine, in whose place each replica finds a volume of its own, which `capsid fault lose-volumes` empties"
    )]
    volume: Option<PathBuf>,

    #[arg(
        last = true,
        help = "What each replica runs, as a process of this machine; without it, a replica is only a socket"
    )]
    program: Vec<String>,
}

#[derive(Args)]
pub(crate) struct ProgramArgs {
    #[arg(long)]
    first: bool,

    launch: PathBuf,
}

// The processes of a replica that runs a program.
pub(crate) fn program(args: &ProgramArgs) -> Result<ExitCode> {
    let stage = if args.first {
        Stage::First
    } else {
        Stage::Launch
    };
    capsid_sim::run(stage, &args.launch)
}

// Where programs and operators reach the simulated cluster.
#[derive(Serialize)]
struct Ready {
    api: PathBuf,

    replicas: Vec<PathBuf>,

    // Where the port of each replica is on this machine.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    ports: Vec<SocketAddr>,
}

pub(crate) async fn run(args: SimArgs, output: Output) -> Result<ExitCode> {
    diagnostic::only_trouble();
    // Kept until the simulator ends, which removes it.
    let temporary = args
        .dir
        .is_none()
        .then(|| temporary("capsid-sim-"))
        .transpose()?;
    let directory = temporary
        .as_ref()
        .map(|directory| directory.path().to_owned())
        .or(args.dir)
        .ok_or_else(|| Error::internal("the simulator has no directory"))?;
    let options = Options {
        directory,
        workers: args.workers,
        name: args.name,
        replicas: args.replicas,
        ledgers: args.ledger,
        buckets: args.bucket,
        handover_ms: args.handover_ms,
        program: (!args.program.is_empty()).then_some(Program {
            argv: args.program,
            port: args.port,
            volume: args.volume,
            logs: None,
        }),
    };
    let mut answers = Ready {
        api: options.api(),
        replicas: options.sockets(),
        ports: Vec::new(),
    };
    let stop = CancellationToken::new();
    if args.watch_stdin {
        let stop = stop.clone();
        // Not a task of the runtime, which would wait for the read as it ends.
        thread::spawn(move || {
            // An error means as well that nobody is left to say more.
            let _ = io::copy(&mut io::stdin(), &mut io::sink());
            stop.cancel();
        });
    }

    let (ready, hears) = oneshot::channel();
    let announced = async {
        let Ok(ports) = hears.await else {
            return Ok(());
        };
        answers.ports = ports;
        // Whoever can't hear of the cluster doesn't end it either.
        announce(&answers, output).inspect_err(|_| stop.cancel())
    };
    let served = capsid_sim::serve(options, remote::tools(), ready, stop.clone());
    let (served, announced) = tokio::join!(served, announced);
    served?;
    announced?;
    Ok(ExitCode::SUCCESS)
}

// The sockets of a simulated cluster belong to whoever started it.
pub(crate) fn temporary(prefix: &str) -> io::Result<TempDir> {
    tempfile::Builder::new()
        .prefix(prefix)
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
}

fn announce(answers: &Ready, output: Output) -> Result<()> {
    let mut out = output::stdout();
    if output.json {
        // One line, since whoever reads it waits for no end of the output.
        output::json(&mut out, answers, false)?;
        return Ok(());
    }

    writeln!(out, "api\t{}", answers.api.display())?;
    for socket in &answers.replicas {
        writeln!(out, "replica\t{}", socket.display())?;
    }

    for port in &answers.ports {
        writeln!(out, "port\t{port}")?;
    }
    Ok(())
}
