use std::{
    num::{NonZeroU8, NonZeroU16},
    path::PathBuf,
    pin::pin,
    process::ExitCode,
};

use capsid_check::{Kind, Service};
use capsid_client::Client;
use capsid_core::diagnostic;
use capsid_error::{Error, Result};
use capsid_model::Name;
use capsid_sim::{Options, Program};
use clap::Args;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{
    check::{failed, options::CheckArgs, report::Files},
    exit,
    mcp::remote,
    output::Output,
    sim::{HANDOVER_MS, temporary},
};

#[derive(Args)]
pub(crate) struct SimArgs {
    #[arg(
        long,
        default_value = "app",
        help = "The name of the service, whose replicas reach each other as `NAME:PORT` and `0.NAME:PORT`"
    )]
    name: Name,

    #[arg(long, help = "The port at which every replica answers its clients")]
    port: NonZeroU16,

    #[arg(long, default_value = "3", help = "How many replicas the service has")]
    replicas: NonZeroU16,

    #[arg(
        long,
        help = "The ledger that the database keeps its data in; the replicas reach the one that holds its claim as `holder.NAME:PORT`"
    )]
    ledger: Option<Name>,

    #[arg(
        long,
        help = "A bucket that every replica may read and write; repeat for several"
    )]
    bucket: Vec<Name>,

    #[arg(long, default_value = "3", help = "How many workers to simulate")]
    workers: NonZeroU8,

    #[arg(
        long,
        value_name = "PATH",
        help = "The absolute path of a directory of this machine, in whose place each replica finds a volume of its own, which `capsid fault lose-volumes` empties"
    )]
    volume: Option<PathBuf>,

    #[command(flatten)]
    check: CheckArgs,

    #[arg(
        last = true,
        required = true,
        help = "What each replica runs, as a process of this machine"
    )]
    program: Vec<String>,
}

// Runs the simulator beside the check, and ends it afterwards.
pub(crate) async fn run(args: SimArgs, output: Output) -> Result<ExitCode> {
    diagnostic::only_trouble();
    let state = temporary("capsid-sim-")?;
    let files = Files::create(args.check.out())?;
    let options = Options {
        directory: state.path().to_owned(),
        workers: args.workers,
        name: args.name.clone(),
        replicas: args.replicas,
        ledgers: args.ledger.iter().cloned().collect(),
        buckets: args.bucket,
        handover_ms: HANDOVER_MS,
        program: Some(Program {
            argv: args.program,
            port: Some(args.port),
            volume: args.volume,
            logs: Some(files.path.clone()),
        }),
    };
    // A process has the clock of its machine, and its volume a part of its disk.
    let without = vec![
        Kind::Clock,
        Kind::DiskSlow,
        Kind::DiskFail,
        Kind::DiskFull,
        Kind::LoseWrites,
    ];
    let database = Service {
        workload: args.name,
        port: args.port,
    };
    let plan = args.check.plan(database, args.ledger, None, without)?;
    let client = Client::new(options.api());
    let (ready, hears) = oneshot::channel();
    let stop = CancellationToken::new();
    let mut served = pin!(capsid_sim::serve(
        options,
        remote::tools(),
        ready,
        stop.clone()
    ));
    let tested = async {
        hears
            .await
            .map_err(|error| Error::internal("the simulator ended").with_source(error))?;
        let say = |line: &str| output.progress(line);
        capsid_check::check(&plan, &client, &files.path, &say)
            .await
            .map_err(failed)
    };
    let reports = tokio::select! {
        ended = &mut served => {
            ended?;
            return Ok(exit::INTERRUPTED.into());
        }
        reports = tested => reports,
    };
    stop.cancel();
    served.await?;
    files.show(&reports?, output)
}
