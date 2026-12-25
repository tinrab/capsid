use std::{
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    process::ExitCode,
    time::Duration,
};

use capsid_client::Client;
use capsid_cluster::{self as cluster, agent};
use capsid_cluster_protocol::sessions::Node;
use capsid_error::{Error, Result};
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
    output::{Output, Table, joined, or_dash},
    peer, session, wait,
};

// A worker reports within a few seconds of its daemon's start.
const REPORT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(flatten)]
    Daemon(DaemonCommand),

    #[command(flatten)]
    Host(HostCommand),
}

#[derive(Subcommand)]
pub(crate) enum DaemonCommand {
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
        about = "Take a GPU out of service: what runs on it keeps running, and nothing else starts there"
    )]
    WithdrawGpu {
        #[arg(help = "The UUID that `capsid node gpus` lists")]
        uuid: String,

        #[arg(
            long,
            default_value = "withdrawn by an operator",
            help = "The reason to record"
        )]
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
}

#[derive(Subcommand)]
pub(crate) enum HostCommand {
    #[command(about = "Show this host's worker: its process and its connection to the controllers")]
    Status(StateDirArgs),

    #[command(about = "Show this host's peer networking")]
    Networking {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(
            long,
            default_value = "worker",
            help = "What this host is in the cluster"
        )]
        role: Role,
    },

    #[command(about = "Set this host's peer networking from a file")]
    ConfigurePeer {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The file that sets this host's peer networking")]
        config: PathBuf,
    },

    #[command(about = "Use the peer identity that replaced this host's old one")]
    ActivatePeer {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The state directory of the new peer identity")]
        peer_state_dir: PathBuf,

        #[arg(long, help = "The peer identity this host has now")]
        expected: PeerId,

        #[arg(
            long,
            default_value = "worker",
            help = "What this host is in the cluster"
        )]
        role: Role,
    },

    #[command(about = "Bind this host's peer identity to its membership")]
    BindPeer {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(
            long,
            default_value = "worker",
            help = "What this host is in the cluster"
        )]
        role: Role,
    },

    #[command(
        about = "Print the proof that a new peer identity belongs to this host, for `capsid cluster replace-peer`"
    )]
    PeerProof {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The state directory of the new peer identity")]
        peer_state_dir: PathBuf,

        #[arg(
            long,
            default_value = "worker",
            help = "What this host is in the cluster"
        )]
        role: Role,
    },

    #[command(
        about = "Join a cluster as another controller, with the file `capsid cluster token` wrote"
    )]
    JoinController {
        #[command(flatten)]
        state: StateDirArgs,

        #[arg(long, help = "The file `capsid cluster token` wrote")]
        enrollment_file: PathBuf,

        #[arg(long, help = "The address where other hosts reach this controller")]
        address: SocketAddr,

        #[arg(
            long,
            help = "Where this controller's daemon will serve the network API; it is stored with the membership, and the daemon listens there unless its own `--api-listen` names another address"
        )]
        api_listen: Option<SocketAddr>,

        #[arg(
            long,
            help = "Move aside the files of the controller that is here, for one that the cluster lost or removed; the sandboxes and volumes of its worker stay"
        )]
        replace: bool,
    },

    #[command(flatten)]
    Membership(membership::Command),
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Daemon(_) => Scope::Daemon,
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
        Command::Daemon(command) => {
            session::run(target, async |client| remote(client, command, output).await).await
        }
        Command::Host(command) => host(command, output).await,
    }
}

async fn remote(client: &Client, command: DaemonCommand, output: Output) -> Result<ExitCode> {
    match command {
        DaemonCommand::Inspect { node } => {
            let found = wait::poll(REPORT_TIMEOUT, async || {
                report(client.get(route::CLUSTER_NODES).await?, node)
            })
            .await?
            .ok_or_else(|| Error::busy("no worker has reported yet"))?;
            output.describe(&found)?;
        }
        DaemonCommand::Gpus { node } => {
            let nodes: Vec<Node> = client.get(route::CLUSTER_NODES).await?;
            let gpus = reported_gpus(nodes, node);
            output.show(&gpus, |out| list_gpus(out, &gpus))?;
        }
        DaemonCommand::WithdrawGpu { uuid, reason } => {
            let reason = Some(reason);
            withdraw(client, &Withdrawal { uuid, reason }, output).await?;
        }
        DaemonCommand::ReturnGpu { uuid } => {
            withdraw(client, &Withdrawal { uuid, reason: None }, output).await?;
        }
        DaemonCommand::AllowEdge { node } => allow_edge(client, node, true, output).await?,
        DaemonCommand::DenyEdge { node } => allow_edge(client, node, false, output).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn withdraw(client: &Client, withdrawal: &Withdrawal, output: Output) -> Result<()> {
    let applied: Withdrawal = client.post(route::CLUSTER_GPUS, withdrawal).await?;
    output.describe(&applied)?;
    Ok(())
}

async fn allow_edge(client: &Client, node: NodeId, allowed: bool, output: Output) -> Result<()> {
    let request = AllowEdge { node, allowed };
    let applied: AllowEdge = client.post(route::CLUSTER_EDGES, &request).await?;
    output.describe(&applied)?;
    Ok(())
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
    let mut table = Table::new("NODE\tGPU\tKIND\tMEMORY\tBUSY\tDRIVER\tSTATE\tRUNTIMES\tHOLDER");
    for HostedGpu { node, gpu } in gpus {
        table.row(format_args!(
            "{node}\t{}\t{}\t{}/{}MiB\t{}\t{}\t{}\t{}\t{}",
            gpu.uuid,
            gpu.kind,
            or_dash(gpu.used.map(|used| used.memory_mib)),
            gpu.memory_mib,
            or_dash(gpu.used.map(|used| format!("{}%", used.busy_percent))),
            gpu.driver,
            gpu.state.kind(),
            joined(&gpu.runtimes),
            or_dash(gpu.holder),
        ));
    }

    table.write(out)?;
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
            "the cluster has several workers; name one that `capsid cluster nodes` lists",
        ));
    }
    Ok(worker.report)
}

async fn host(command: HostCommand, output: Output) -> Result<ExitCode> {
    match command {
        HostCommand::Status(args) => {
            output.describe(&agent::status(&args.state_dir)?)?;
        }
        HostCommand::Networking { state, role } => {
            output.describe(&peers::inspect(&state.state_dir, role).await?)?;
        }
        HostCommand::BindPeer { state, role } => {
            output.describe(&peers::bind(&state.state_dir, role).await?)?;
        }
        HostCommand::ConfigurePeer { state, config } => {
            let config = peer::profile(&config).await?;
            output.describe(&peers::configure_profile(&state.state_dir, &config)?)?;
        }
        HostCommand::ActivatePeer {
            state,
            peer_state_dir,
            expected,
            role,
        } => {
            output.describe(&peers::activate(
                &state.state_dir,
                expected,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::PeerProof {
            state,
            peer_state_dir,
            role,
        } => {
            output.describe(&peers::replacement_proof(
                &state.state_dir,
                &peer_state_dir,
                role,
            )?)?;
        }
        HostCommand::JoinController {
            state,
            enrollment_file,
            address,
            api_listen,
            replace,
        } => {
            let joined = cluster::join_controller(
                &state.state_dir,
                &private_read(&enrollment_file)?,
                address,
                api_listen,
                replace,
            )
            .await?;
            output.line(
                &joined,
                format_args!("joined as controller {}", joined.member),
            )?;
        }
        HostCommand::Membership(command) => {
            return membership::run(command, Role::Worker, output).await;
        }
    }
    Ok(ExitCode::SUCCESS)
}
