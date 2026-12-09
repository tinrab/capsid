mod access;
mod activity;
mod bundle;
mod checkpoint;
mod cli;
mod cluster;
mod context;
mod daemon;
mod definition;
mod doctor;
mod durable;
mod egress;
mod events;
mod exit;
mod hook;
mod http;
mod identity;
mod image;
mod instance;
mod issuer;
mod job_group;
mod keyring;
mod ledger;
mod membership;
mod node;
mod output;
mod peer;
mod pool;
mod private_network;
mod profile;
mod project;
mod proxy;
mod recovery;
mod registry;
mod script;
mod secret;
mod service;
mod session;
mod snapshot;
mod ssh;
#[cfg(test)]
mod testing;
mod token;
mod usage;
mod version;
mod volume;
mod wait;
mod workload;
mod workspace;

use std::process::ExitCode;

use capsid_client::Client;
use capsid_daemon::internal;
use capsid_error::Result;
use capsid_model::{Category, api::ALL_PROJECTS};
use capsid_protocol::ErrorReport;
use clap::Parser;

use crate::cli::{Cli, Commands};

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
        Commands::Version => version::run(json),
        Commands::Doctor(args) => doctor::run(args, json),
        Commands::Recovery(command) => recovery::run(command, json),
        Commands::Cluster(cluster::Command::Snapshot(command)) if command.offline() => {
            snapshot::run_offline(command, json)
        }
        Commands::Internal(arguments) => {
            internal::run(arguments.args)?;
            Ok(ExitCode::SUCCESS)
        }
        Commands::Context(command) => context::run(command, json),
        Commands::Ssh(args) => ssh::run(args, context),
        Commands::Transport(args) => block_on(ssh::transport(args, socket)),
        Commands::Up(args) => block_on(service::up(args, socket, json)),
        Commands::Daemon(args) => block_on(daemon::run(*args, socket)),
        Commands::Worker(args) => block_on(daemon::worker(*args)),
        Commands::Peer(command) => block_on(peer::run(command, json)),
        Commands::Proxy(command) => block_on(proxy::run(command, json)),
        Commands::Node(command) => block_on(node::run(command, target, json)),
        Commands::Keyring(command) => block_on(keyring::run(command, target, json)),
        Commands::Identity(command) => connected(target, async |client| {
            identity::run(command, client, json).await
        }),
        Commands::Secret(command) => connected(target, async |client| {
            secret::run(command, client, json).await
        }),
        Commands::Hook(command) => connected(target, async |client| {
            hook::run(command, client, json).await
        }),
        Commands::Issuer(command) => connected(target, async |client| {
            issuer::run(command, client, json).await
        }),
        Commands::Instance(command) => connected(target, async |client| {
            instance::run(command, client, json).await
        }),
        Commands::Checkpoint(command) => connected(target, async |client| {
            checkpoint::run(command, client, json).await
        }),
        Commands::Workload(command) => connected(target, async |client| {
            workload::run(command, client, json).await
        }),
        Commands::JobGroup(command) => connected(target, async |client| {
            job_group::run(command, client, json).await
        }),
        Commands::Pool(command) => connected(target, async |client| {
            pool::run(command, client, json).await
        }),
        Commands::Durable(command) => connected(target, async |client| {
            durable::run(command, client, json).await
        }),
        Commands::Script(command) => connected(target, async |client| {
            script::run(command, client, json).await
        }),
        Commands::Image(command) => connected(target, async |client| {
            image::run(command, client, json).await
        }),
        Commands::Volume(command) => connected(target, async |client| {
            volume::run(command, client, json).await
        }),
        Commands::Bundle(command) => connected(target, async |client| {
            bundle::run(command, client, json).await
        }),
        Commands::Network(command) => connected(target, async |client| {
            private_network::run(command, client, json).await
        }),
        Commands::Ledger(command) => connected(target, async |client| {
            ledger::run(command, client, json).await
        }),
        Commands::Registry(command) => connected(target, async |client| {
            registry::run(command, client, json).await
        }),
        Commands::Egress(command) => connected(target, async |client| {
            egress::run(command, client, json).await
        }),
        Commands::Workspace(command) => connected(target, async |client| {
            workspace::run(command, client, json).await
        }),
        Commands::Cluster(command) => connected(target, async |client| {
            cluster::run(command, client, json).await
        }),
        Commands::Project(command) => connected(target, async |client| {
            project::run(*command, client, json).await
        }),
        Commands::Profile(command) => connected(target, async |client| {
            profile::run(*command, client, json).await
        }),
        Commands::Token(command) => connected(target, async |client| {
            token::run(command, client, json).await
        }),
        Commands::Access(command) => connected(target, async |client| {
            access::run(command, client, json).await
        }),
        Commands::Role(command) => connected(target, async |client| {
            access::run_role(command, client, json).await
        }),
        Commands::Whoami => {
            let kept = context::kept_credentials(target.context, target.socket);
            connected(target, async |client| {
                token::whoami(client, kept.as_deref(), json).await
            })
        }
        Commands::Activity(args) => connected(target, async |client| {
            activity::run(args, client, json).await
        }),
        Commands::Events(args) => {
            connected(target, async |client| events::run(args, client, json).await)
        }
        Commands::Usage(args) => {
            connected(target, async |client| usage::run(args, client, json).await)
        }
    }
}

fn connected(
    target: session::Target<'_>,
    command: impl AsyncFnOnce(&Client) -> Result<ExitCode>,
) -> Result<ExitCode> {
    block_on(session::run(target, command))
}

fn block_on(command: impl Future<Output = Result<ExitCode>>) -> Result<ExitCode> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(command)
}
