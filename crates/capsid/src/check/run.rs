use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{Name, private_network::ServicePort};
use clap::Args;
use tokio::signal::unix::{SignalKind, signal};

use crate::{
    check::{
        failed,
        options::{CheckArgs, service},
        report::Files,
    },
    exit,
    output::Output,
};

#[derive(Args)]
pub(crate) struct RunArgs {
    #[arg(
        value_name = "SERVICE:PORT",
        help = "The service whose replicas are the database, and the port at which each answers its clients"
    )]
    service: ServicePort,

    #[arg(
        long,
        help = "The ledger that the database keeps its data in; without it, the only one that its replicas append to"
    )]
    ledger: Option<Name>,

    #[arg(
        long,
        value_name = "SERVICE:PORT",
        help = "A service that follows the database, such as an index, which has to answer `GET /kv/KEY` as the database does within a minute after each run"
    )]
    follower: Option<ServicePort>,

    #[command(flatten)]
    check: CheckArgs,
}

pub(crate) async fn run(args: RunArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let follower = args.follower.as_ref().map(service).transpose()?;
    let plan = args
        .check
        .plan(service(&args.service)?, args.ledger, follower, Vec::new())?;
    let files = Files::create(args.check.out())?;
    let say = |line: &str| output.progress(line);
    let mut interrupts = signal(SignalKind::interrupt())?;
    // The faults that an interrupt leaves behind end at their time.
    let reports = tokio::select! {
        reports = capsid_check::check(&plan, client, &files.path, &say) => reports,
        _ = interrupts.recv() => return Ok(exit::INTERRUPTED.into()),
    };
    files.show(&reports.map_err(failed)?, output)
}
