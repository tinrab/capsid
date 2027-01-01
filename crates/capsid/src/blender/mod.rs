pub(crate) mod exec;
mod run;
pub(crate) mod start;

use std::process::ExitCode;

use capsid_client::Client;
use capsid_error::Result;
use clap::Subcommand;

use crate::output::Output;

// The official archive of Blender on Debian, from Docker Hub.
const IMAGE: &str = "docker.io/blendergrid/blender:5.3.1@sha256:48f93f30b32dc3e459ab2683d17ec74beb6128cd3ad5af5843c500a36faedd6b";

const WORKING_DIRECTORY: &str = "/work";

// Without a network, Blender would wait for one.
const OFFLINE: &str = "--offline-mode";

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        about = "Run Blender in the background on the files of this directory, once or once per input"
    )]
    Run(Box<run::RunArgs>),

    #[command(
        about = "Start a sandbox where Blender stays open, and wait until it takes code from `capsid blender exec`"
    )]
    Start(Box<start::StartArgs>),

    #[command(
        about = "Run Python code in a Blender that stays open, from standard input or --code, and print its result as JSON"
    )]
    Exec(exec::ExecArgs),
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Run(args) => run::run(client, *args, output).await,
        Command::Start(args) => start::run(client, *args, output).await,
        Command::Exec(args) => exec::run(client, args).await,
    }
}
