use std::process::ExitCode;

use cell::error::Result;
use clap::Subcommand;

use crate::{cli::StateDirArgs, output};

#[derive(Subcommand)]
pub(crate) enum Command {
    Inspect(StateDirArgs),
}

pub(crate) fn run(command: Command) -> Result<ExitCode> {
    match command {
        Command::Inspect(args) => {
            let inventory = cell::recovery::inspect(&args.state_dir)?;
            output::print_json(&inventory)?;
            Ok(if inventory.quiescent {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
    }
}
