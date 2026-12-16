mod access;
mod activity;
mod api;
mod bucket;
mod build;
mod bundle;
mod ca;
mod call_output;
mod certificate;
mod checkpoint;
mod cli;
mod cluster;
mod context;
mod conversion;
mod daemon;
mod dataset;
mod definition;
mod doctor;
mod durable;
mod egress;
mod events;
mod exit;
mod function;
mod hook;
mod http;
mod identity;
mod image;
mod instance;
mod issuer;
mod job_group;
mod keyring;
mod kms;
mod ledger;
mod limits;
mod log_sink;
mod membership;
mod node;
mod output;
mod peer;
mod pending;
mod pool;
mod price;
mod private_network;
mod profile;
mod project;
mod proxy;
mod recovery;
mod registry;
mod route;
mod script;
mod secret;
mod service;
mod session;
mod snapshot;
mod ssh;
mod token;
mod top;
mod usage;
mod version;
mod volume;
mod wait;
mod workload;
mod workspace;

use std::process::ExitCode;

use capsid_core::{Category, ErrorReport};
use capsid_daemon::internal;
use capsid_error::Result;
use capsid_model::api::ALL_PROJECTS;
use clap::Parser;
use tokio::runtime;

use crate::{
    cli::{Cli, Commands},
    output::Output,
};

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => code,
        Err(error) if output::closed(&error) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("capsid: {}", error.report());
            // Every wait that gives up exits like timeout(1).
            if error.category() == Category::TimedOut {
                ExitCode::from(exit::TIMED_OUT)
            } else {
                ExitCode::FAILURE
            }
        }
    }
}

fn run(cli: Cli) -> Result<ExitCode> {
    cli.validate_target()?;
    let Cli {
        socket,
        context,
        json,
        project,
        all_projects,
        command,
    } = cli;
    let output = Output { json };
    let context = context.as_deref();
    let socket = socket.as_deref();
    let project = if all_projects {
        Some(ALL_PROJECTS.to_owned())
    } else {
        project
    };
    let target = session::Target {
        context,
        socket,
        project: project.as_deref(),
    };
    // Internal tasks, doctor, and recovery inspection run without a Tokio
    // runtime; some of them build their own.
    match command {
        Commands::Version => version::run(output),
        Commands::Doctor(args) => doctor::run(args, output),
        Commands::Recovery(command) => recovery::run(command, output),
        Commands::Cluster(cluster::Command::Snapshot(command)) if command.offline() => {
            snapshot::run_offline(command, output)
        }
        Commands::Internal(arguments) => {
            internal::run(arguments.args)?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Context(command) => context::run(command, output),
        Commands::Ssh(args) => ssh::run(args, context),
        Commands::Transport(args) => block_on(ssh::transport(args, socket)),
        Commands::Up(args) => block_on(service::up(args, socket, output)),
        Commands::Daemon(args) => block_on(daemon::run(*args, socket)),
        Commands::Worker(args) => block_on(daemon::worker(*args)),
        Commands::Peer(command) => block_on(peer::run(command, output)),
        Commands::Proxy(command) => block_on(proxy::run(command, output)),
        Commands::Node(command) => block_on(node::run(command, target, output)),
        Commands::Keyring(command) => block_on(keyring::run(command, target, output)),
        Commands::Cluster(command) => block_on(session::run(target, async |client| {
            cluster::run(command, client, output).await
        })),
        Commands::Connected(command) => block_on(session::run(target, async |client| {
            command.run(client, target, output).await
        })),
    }
}

fn block_on(command: impl Future<Output = Result<ExitCode>>) -> Result<ExitCode> {
    runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(command)
}
