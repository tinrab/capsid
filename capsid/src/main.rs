mod access;
mod activity;
mod address;
mod api;
mod browser;
mod bucket;
mod build;
mod bundle;
mod ca;
mod call_output;
mod certificate;
mod checkpoint;
mod cli;
mod cluster;
mod cluster_up;
mod context;
mod conversion;
mod daemon;
mod dataset;
mod definition;
mod dev;
mod doctor;
mod download;
mod durable;
mod egress;
mod events;
mod exit;
mod fault;
mod function;
mod hook;
mod http;
mod identity;
mod image;
mod install;
mod instance;
mod issuer;
mod job_group;
mod keyring;
mod kind;
mod kms;
mod ledger;
mod limits;
mod log_sink;
mod mcp;
mod membership;
mod node;
mod oidc;
mod output;
mod peer;
mod pending;
mod piped;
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
mod sign_in;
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

use std::{env, process::ExitCode};

use capsid_core::{Category, ErrorReport};
use capsid_daemon::internal;
use capsid_error::Result;
use capsid_model::api::{ALL_PROJECTS, FailureBody, exit_code};
use clap::Parser;
use tokio::runtime;

use crate::{
    cli::{Cli, Commands},
    output::Output,
};

fn main() -> ExitCode {
    // Read before clap, so that a command line clap refuses fails as JSON too.
    let json = cli::json_requested(env::args_os().skip(1));
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) if !json || !error.use_stderr() => error.exit(),
        Err(error) => {
            let reason = error.render().to_string();
            return fail(Category::InvalidInput, reason.trim(), true);
        }
    };
    match run(cli) {
        Ok(code) => code,
        Err(error) if output::closed(&error) => ExitCode::SUCCESS,
        Err(error) => fail(error.category(), &error.report().to_string(), json),
    }
}

// Prints a failure, as one JSON line under `--json`, and exits with its
// category's code.
fn fail(category: Category, reason: &str, json: bool) -> ExitCode {
    if json {
        let body = FailureBody {
            failure: category,
            reason: reason.into(),
        };
        eprintln!("{}", serde_json::to_string(&body).unwrap_or_default());
    } else {
        eprintln!("capsid: {reason}");
    }
    ExitCode::from(exit_code(category))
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
        Commands::Ssh(mut args) => match args.command.take() {
            Some(ssh::SshCommand::Setup(setup)) => block_on(sign_in::setup(setup, context, output)),
            None => ssh::run(args, context),
        },
        Commands::Login(args) => block_on(sign_in::login(args, context, output)),
        Commands::Logout => block_on(sign_in::logout(context, output)),
        Commands::Transport(args) => block_on(ssh::transport(args, socket)),
        Commands::Up(args) => block_on(service::up(args, socket, output)),
        Commands::Install(args) => block_on(install::install(args, output)),
        Commands::Uninstall(args) => block_on(install::uninstall(args, output)),
        Commands::Daemon(args) => block_on(daemon::run(*args, socket)),
        Commands::Worker(args) => block_on(daemon::worker(*args)),
        Commands::Peer(command) => block_on(peer::run(command, output)),
        Commands::Proxy(command) => block_on(proxy::run(command, output)),
        Commands::Node(command) => block_on(node::run(command, target, output)),
        Commands::Keyring(command) => block_on(keyring::run(command, target, output)),
        Commands::Cluster(cluster::Command::Up(args)) => block_on(cluster_up::up(args, output)),
        Commands::Cluster(cluster::Command::Down(args)) => block_on(cluster_up::down(args, output)),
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
