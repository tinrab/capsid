use std::process::ExitCode;

use capsid_error::Result;
use clap::Subcommand;

use crate::{cli::StateDirArgs, output::Output};

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect(StateDirArgs),
}

pub(crate) fn run(command: Command, output: Output) -> Result<ExitCode> {
    match command {
        Command::Inspect(args) => {
            let inventory = capsid_recovery::inspect(&args.state_dir)?;
            output.describe(&inventory)?;
            Ok(if inventory.quiescent {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}
