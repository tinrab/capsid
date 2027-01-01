// `capsid check`: tests of databases, on a cluster or in the simulator, and of
// what their clients recorded.

mod history;
mod options;
mod report;
mod run;
mod sim;

use std::process::ExitCode;

use capsid_error::{Error, Result};
use clap::Subcommand;

use crate::{
    cli::Scope,
    output::Output,
    session::{self, Target},
};

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Test a database that runs as a service: clients use it while faults hit it, and their answers are checked"
    )]
    Run(run::RunArgs),

    #[command(about = "Test a database in the same way in the simulator, before it is deployed")]
    Sim(sim::SimArgs),

    #[command(
        about = "Check what the clients of a database recorded: whether some order of their operations explains every answer"
    )]
    History(history::HistoryArgs),
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Run(_) => Scope::Daemon,
            Self::Sim(_) | Self::History(_) => Scope::Host,
        }
    }
}

pub(crate) async fn run(command: Command, target: Target<'_>, output: Output) -> Result<ExitCode> {
    match command {
        Command::Run(args) => {
            session::run(target, async |client| run::run(args, client, output).await).await
        }
        Command::Sim(args) => sim::run(args, output).await,
        Command::History(args) => history::run(&args, output),
    }
}

fn failed(error: capsid_check::Error) -> Error {
    Error::failure(error.category(), "the check can't be made").with_source(error)
}
