use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use capsid_model::{Name, private_network::ServicePort};
use clap::Args;

use crate::{
    check::{failed, options::CheckArgs, report::Files},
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

    #[command(flatten)]
    check: CheckArgs,
}

pub(crate) async fn run(args: RunArgs, client: &Client, output: Output) -> Result<ExitCode> {
    let workload = args.service.service.as_str().parse()?;
    let plan = args
        .check
        .plan(workload, args.service.port, args.ledger, Vec::new())?;
    let files = Files::create(args.check.out())?;
    let say = |line: &str| output.progress(line);
    let reports = capsid_check::check(&plan, client, &files.path, &say)
        .await
        .map_err(failed)?;
    files.show(&reports, output)
}
