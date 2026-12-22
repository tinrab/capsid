use std::{
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_cluster::{self as cluster, agent};
use capsid_cluster_protocol::sessions::Node;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::private_read;
use capsid_membership::peers;
use capsid_model::{
    NodeId,
    api::route,
    cluster::Role,
    edge::AllowEdge,
    gpu::{Gpu, Withdrawal},
};
use capsid_p2p::PeerId;
use capsid_placement::node::Report;
use clap::Subcommand;
use serde::Serialize;

use crate::{
    cli::{Scope, StateDirArgs},
    membership,
    output::Output,
    peer, session, wait,
};

// A worker reports within a few seconds of its daemon's start.
const REPORT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(about = "Show what a worker reports: its capacity, runtimes, and capabilities")]
    Inspect {
        #[arg(help = "The worker; the only one by default")]
        node: Option<NodeId>,
    },

    #[command(
        about = "List the GPUs of every worker: their kinds, who holds them, and why one takes no work"
    )]
    Gpus {
        #[arg(help = "The worker; all of them by default")]
        node: Option<NodeId>,
    },

    #[command(
        about = "Take a GPU out of service: what runs on it goes on, and nothing else starts there"
    )]
    WithdrawGpu {
        #[arg(help = "The UUID that capsid node gpus lists")]
        uuid: String,

        #[arg(long, default_value = "withdrawn by an operator")]
        reason: String,
    },

    #[command(about = "Put a GPU back into service")]
    ReturnGpu { uuid: String },

    #[command(
        about = "Let a worker that runs with --edge have the routes and API keys of every project"
    )]
    AllowEdge { node: NodeId },

    #[command(about = "Take the routes and API keys of every project from a worker")]
    DenyEdge { node: NodeId },

    #[command(flatten)]
    Host(HostCommand),
}

#[derive(Subcommand)]
pub(crate) enum HostCommand {
    Status(StateDirArgs),

    Networking {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    ConfigurePeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        config: PathBuf,
    },

    ActivatePeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long)]
        expected: PeerId,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    BindPeer {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    PeerProof {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        peer_state_dir: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,
    },

    JoinController {
        #[arg(long)]
        state_dir: StateRoot,

        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        address: SocketAddr,

        #[arg(
            long,
            help = "Where this controller's daemon will serve the network API; it is stored with the membership, and the daemon listens there unless its own `--api-listen` names another address"
        )]
        api_listen: Option<SocketAddr>,
    },

    #[command(flatten)]
    Membership(membership::Command),
}

#[derive(Serialize)]
struct Joined {
    member: u64,
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Inspect { .. }
            | Self::Gpus { .. }
            | Self::WithdrawGpu { .. }
            | Self::ReturnGpu { .. }
            | Self::AllowEdge { .. }
            | Self::DenyEdge { .. } => Scope::Daemon,
            Self::Host(_) => Scope::Host,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    output: Output,
) -> Result<ExitCode> {
    match command {
        Command::Inspect { node } => {
            session::run(target, async |client| {
                let found = wait::poll(REPORT_TIMEOUT, async || {
                    report(client.get(route::CLUSTER_NODES).await?, node)
                })
                .await?
                .ok_or_else(|| Error::busy("no worker has reported yet"))?;
                output.describe(&found)?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::Gpus { node } => {
            session::run(target, async |client| {
                let nodes: Vec<Node> = client.get(route::CLUSTER_NODES).await?;
                let gpus = reported_gpus(nodes, node);
                output.show(&gpus, |out| list_gpus(out, &gpus))?;
                Ok(ExitCode::SUCCESS)
            })
            .await
        }
        Command::WithdrawGpu { uuid, reason } => {
            let reason = Some(reason);
            withdraw(target, Withdrawal { uuid, reason }, output).await
        }
        Command::ReturnGpu { uuid } => {
            withdraw(target, Withdrawal { uuid, reason: None }, output).await
        }
        Command::AllowEdge { node } => {
            let request = AllowEdge {
                node,
                allowed: true,
            };
            allow_edge(target, request, output).await
        }
        Command::DenyEdge { node } => {
            let request = AllowEdge {
                node,
                allowed: false,
            };
            allow_edge(target, request, output).await
        }
        Command::Host(command) => host(command, output).await,
    }
}

async fn withdraw(
    target: session::Target<'_>,
    withdrawal: Withdrawal,
    output: Output,
) -> Result<ExitCode> {
    session::run(target, async |client| {
        let applied: Withdrawal = client.post(route::CLUSTER_GPUS, &withdrawal).await?;
        output.describe(&applied)?;
        Ok(ExitCode::SUCCESS)
    })
    .await
}

async fn allow_edge(
    target: session::Target<'_>,
    request: AllowEdge,
    output: Output,
) -> Result<ExitCode> {
    session::run(target, async |client| {
        let applied: AllowEdge = client.post(route::CLUSTER_EDGES, &request).await?;
        output.describe(&applied)?;
        Ok(ExitCode::SUCCESS)
    })
    .await
}

#[derive(Serialize)]
struct HostedGpu {
    node: NodeId,

    #[serde(flatten)]
    gpu: Gpu,
}

fn reported_gpus(nodes: Vec<Node>, wanted: Option<NodeId>) -> Vec<HostedGpu> {
    nodes
        .into_iter()
        .filter(|node| wanted.is_none_or(|wanted| node.id == wanted))
        .flat_map(|node| {
            let id = node.id;
            node.report
                .into_iter()
                .flat_map(|report| report.capacity.gpus)
                .map(move |gpu| HostedGpu { node: id, gpu })
        })
        .collect()
}

fn list_gpus(out: &mut impl Write, gpus: &[HostedGpu]) -> io::Result<()> {
    writeln!(
        out,
        "NODE\tGPU\tKIND\tMEMORY\tBUSY\tDRIVER\tSTATE\tRUNTIMES\tHOLDER"
    )?;
    for HostedGpu { node, gpu } in gpus {
        let state = gpu.state.kind();
        let runtimes: Vec<_> = gpu.runtimes.iter().map(ToString::to_string).collect();
        writeln!(
            out,
            "{node}\t{}\t{}\t{}/{}MiB\t{}\t{}\t{state}\t{}\t{}",
            gpu.uuid,
            gpu.kind,
            gpu.used
                .map_or_else(|| "-".to_owned(), |used| used.memory_mib.to_string()),
            gpu.memory_mib,
            gpu.used
                .map_or_else(|| "-".to_owned(), |used| format!("{}%", used.busy_percent)),
            gpu.driver,
            if runtimes.is_empty() {
                "-".to_owned()
            } else {
                runtimes.join(",")
            },
            gpu.holder
                .map_or_else(|| "-".to_owned(), |holder| holder.to_string()),
        )?;
    }

    for HostedGpu { gpu, .. } in gpus {
        if let Some(reason) = gpu.state.reason() {
            writeln!(out, "{}: {reason}", gpu.uuid)?;
        }

        for (runtime, refusal) in &gpu.refusals {
            writeln!(out, "{}: not under {runtime}: {refusal}", gpu.uuid)?;
        }
    }
    Ok(())
}

// `None` while the worker, such as one whose daemon has just started, has yet to
// join or report.
fn report(nodes: Vec<Node>, wanted: Option<NodeId>) -> Result<Option<Report>> {
    let mut workers = nodes
        .into_iter()
        .filter(|node| node.role == Role::Worker && wanted.is_none_or(|wanted| node.id == wanted));
    let Some(worker) = workers.next() else {
        return match wanted {
            Some(_) => Err(Error::not_found("no such worker")),
            None => Ok(None),
        };
    };
    if workers.next().is_some() {
        return Err(Error::invalid(
            "the cluster has several workers; name one that capsid cluster nodes lists",
        ));
    }
    Ok(worker.report)
}

async fn host(command: HostCommand, output: Output) -> Result<ExitCode> {
    match command {
        HostCommand::Status(args) => {
            output.describe(&agent::status(&args.state_dir)?)?;
        }
        HostCommand::Networking { state_dir, role } => {
            output.describe(&peers::inspect(&state_dir, role).await?)?;
        }
        HostCommand::BindPeer { state_dir, role } => {
            output.describe(&peers::bind(&state_dir, role).await?)?;
        }
        HostCommand::ConfigurePeer { state_dir, config } => {
            let config = peer::profile(&config).await?;
            output.describe(&peers::configure_profile(&state_dir, &config)?)?;
        }
        HostCommand::ActivatePeer {
            state_dir,
            peer_state_dir,
            expected,
            role,
        } => {
            output.describe(&peers::activate(
                &state_dir,
                expected,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::PeerProof {
            state_dir,
            peer_state_dir,
            role,
        } => {
            output.describe(&peers::replacement_proof(
                &state_dir,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::JoinController {
            state_dir,
            enrollment_file,
            address,
            api_listen,
        } => {
            let member = cluster::join_controller(
                &state_dir,
                &private_read(&enrollment_file)?,
                address,
                api_listen,
            )
            .await?;
            output.show(&Joined { member }, |out| {
                writeln!(out, "joined as controller member {member}")
            })?;
        }
        HostCommand::Membership(command) => {
            return membership::run(command, Role::Worker, output).await;
        }
    }
    Ok(ExitCode::SUCCESS)
}
