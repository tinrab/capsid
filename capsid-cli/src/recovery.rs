use std::process::ExitCode;

use capsid::error::Result;
use clap::Subcommand;

use crate::{cli::StateDirArgs, output};

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect(StateDirArgs),
}

pub(crate) fn run(command: Command, json: bool) -> Result<ExitCode> {
    match command {
        Command::Inspect(args) => {
            let inventory = capsid::recovery::inspect(&args.state_dir)?;
            output::describe(json, &inventory)?;
            Ok(if inventory.quiescent {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}
