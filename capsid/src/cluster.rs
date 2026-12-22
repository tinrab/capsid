use std::{
    fs,
    io::{self, Write},
    net::SocketAddr,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_authority::ControllerStatus;
use capsid_client::Client;
use capsid_cluster_protocol::{
    BindRequest, Binding, Grant, InitRequest, RecoveryCertificate, RecoveryRequest, ReplaceRequest,
    TokenRequest,
    sessions::{Availability, Node},
};
use capsid_cluster_registry::relay;
use capsid_core::{Category, millis, units::GIB};
use capsid_error::{Error, Result};
use capsid_identity::{ControlTransport, Info, private_read};
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    api::{self, Revocation, SshHostKey, route},
    cluster::{Endpoint, Labels, Role},
    drain::{Blocker, DrainRequest, Inspection as Drain, Phase},
    failure::LostWorker,
};
use capsid_p2p::PeerId;
use capsid_protocol::ContentDigest;
use capsid_proxy::{FenceReceipt, FenceRequest, Ownership};
use clap::{Args, Subcommand};
use serde::{Serialize, de::DeserializeOwned};
use tokio::time;

use crate::{
    address,
    cli::{RequestArgs, Scope, parse},
    cluster_up,
    conversion::to_u32,
    output::{JsonFile, Output},
    peer, snapshot,
};

const DRAIN_INTERVAL: Duration = Duration::from_millis(250);

const MAX_TOKEN_TTL_SECONDS: u64 = 3600;

const MAX_DRAIN_TIMEOUT_SECONDS: u64 = 86_400;

const SSH_PORT: u16 = 22;

#[derive(Serialize)]
struct Written<'a> {
    path: &'a Path,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Snapshots of the controllers' state for backups, and restores from them"
    )]
    Snapshot(snapshot::Command),

    #[command(
        about = "Bring the hosts of a cluster file to what it says, over your own ssh: install the release, start or join the cluster, and add a context for you"
    )]
    Up(cluster_up::UpArgs),

    #[command(about = "Stop the cluster of a cluster file, or take one host out of it")]
    Down(cluster_up::DownArgs),

    Init(InitArgs),

    Inspect,

    Networking,

    Controllers,

    ControllerRemove {
        member: u64,
    },

    Relays,

    #[command(subcommand, about = "Addresses that several edges serve")]
    Address(address::Command),

    #[command(about = "The SSH gateway's host key as a line of OpenSSH's known_hosts")]
    SshHostKey(SshHostKeyArgs),

    Peers,

    ReplacePeer {
        #[arg(long)]
        expected: PeerId,

        #[arg(long)]
        proof: PathBuf,
    },

    Nodes,

    Token(TokenArgs),

    Revoke {
        node: NodeId,
    },

    #[command(
        about = "Declare a worker gone for good: it is revoked, its executions count as failed, and its volumes as lost, so that sandboxes, services, and jobs can come back elsewhere"
    )]
    Forget {
        node: NodeId,

        #[command(flatten)]
        request: RequestArgs,
    },

    ProxyOwnership {
        node: NodeId,
    },

    FenceProxy(FenceArgs),

    Drain(DrainArgs),

    Resume {
        node: NodeId,

        #[command(flatten)]
        request: RequestArgs,
    },

    DrainStatus {
        node: NodeId,
    },

    Recover(RecoverArgs),
}

#[derive(Args)]
pub(crate) struct SshHostKeyArgs {
    #[arg(long, help = "The name clients connect to, such as ssh.acme.example")]
    host: String,

    #[arg(long, help = "The gateway's port, when it isn't 22")]
    port: Option<u16>,
}

#[derive(Args)]
pub(crate) struct InitArgs {
    #[arg(long)]
    endpoint: Endpoint,

    #[arg(long)]
    peer_config: Option<PathBuf>,

    #[arg(long)]
    control_transport: Option<ControlTransport>,

    #[arg(
        long,
        help = "The network API address to record for this controller; the daemon's `--api-listen` is used when this is absent"
    )]
    api_listen: Option<SocketAddr>,
}

#[derive(Args)]
pub(crate) struct TokenArgs {
    #[arg(long = "output")]
    file: PathBuf,

    #[arg(long, default_value = "worker")]
    role: Role,

    #[arg(
        long,
        default_value = "15m",
        value_parser = parse::duration,
        help = "How long the enrollment token stays valid, from 1s to 1h"
    )]
    ttl: Duration,
}

#[derive(Args)]
pub(crate) struct FenceArgs {
    node: NodeId,

    #[arg(long)]
    expected_sha256: ContentDigest,

    #[arg(long)]
    evidence: String,
}

#[derive(Args)]
pub(crate) struct DrainArgs {
    node: NodeId,

    #[arg(
        long,
        default_value = "300s",
        value_parser = parse::duration,
        help = "How long the drain waits for the node's work to leave, from 1s to 1d"
    )]
    timeout: Duration,

    #[command(flatten)]
    request: RequestArgs,

    #[arg(short = 'd', long)]
    detach: bool,
}

#[derive(Args)]
pub(crate) struct RecoverArgs {
    node: NodeId,

    #[arg(long)]
    request: PathBuf,

    #[arg(long = "output")]
    file: PathBuf,
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Snapshot(command) if command.offline() => Scope::Host,
            Self::Up(_) | Self::Down(_) => Scope::Host,
            _ => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(command: Command, client: &Client, output: Output) -> Result<ExitCode> {
    match command {
        Command::Snapshot(snapshot::Command::Save { file }) => {
            snapshot::save(client, &file, output).await
        }
        Command::Snapshot(command) => snapshot::run_offline(command, output),
        Command::Up(args) => cluster_up::up(args, output).await,
        Command::Down(args) => cluster_up::down(args, output).await,
        Command::Init(args) => init(client, args, output).await,
        Command::Inspect => describe::<Info>(client, route::CLUSTER, output).await,
        // The networking report embeds the peer runtime's own inspection,
        // which the command relays without interpreting.
        Command::Networking => {
            describe::<serde_json::Value>(client, route::CLUSTER_NETWORKING, output).await
        }
        Command::Controllers => {
            let status: ControllerStatus = client.get(route::CLUSTER_CONTROLLERS).await?;
            output.show(&status, |out| controllers(out, &status))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::ControllerRemove { member } => {
            let status: ControllerStatus = client
                .post_empty(&route::cluster_controller_remove(member))
                .await?;
            output.describe(&status)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Relays => {
            describe::<Vec<relay::Inspection>>(client, route::CLUSTER_RELAYS, output).await
        }
        Command::Address(command) => address::run(command, client, output).await,
        Command::SshHostKey(args) => ssh_host_key(client, args, output).await,
        Command::Peers => describe::<Vec<Binding>>(client, route::CLUSTER_PEERS, output).await,
        Command::ReplacePeer { expected, proof } => {
            replace_peer(client, expected, &proof, output).await
        }
        Command::Nodes => {
            let nodes: Vec<Node> = client.get(route::CLUSTER_NODES).await?;
            output.show(&nodes, |out| list_nodes(out, &nodes))?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Token(args) => token(client, args, output).await,
        Command::Revoke { node } => {
            let revocation: Revocation =
                client.post_empty(&route::cluster_node_revoke(node)).await?;
            output.describe(&revocation)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Forget { node, request } => forget(client, node, request, output).await,
        Command::ProxyOwnership { node } => {
            let path = route::cluster_node_proxy_ownership(node);
            describe::<Ownership>(client, &path, output).await
        }
        Command::FenceProxy(args) => fence_proxy(client, args, output).await,
        Command::Drain(args) => drain(client, args, output).await,
        Command::Resume { node, request } => resume(client, node, request, output).await,
        Command::DrainStatus { node } => {
            describe::<Drain>(client, &route::cluster_node_drain(node), output).await
        }
        Command::Recover(args) => recover(client, args, output).await,
    }
}

async fn describe<T: DeserializeOwned + Serialize>(
    client: &Client,
    path: &str,
    output: Output,
) -> Result<ExitCode> {
    let value: T = client.get(path).await?;
    output.describe(&value)?;
    Ok(ExitCode::SUCCESS)
}

async fn ssh_host_key(client: &Client, args: SshHostKeyArgs, output: Output) -> Result<ExitCode> {
    let key: SshHostKey = client.get(route::CLUSTER_SSH_HOST_KEY).await?;
    // OpenSSH looks a host on another port up as `[host]:port`.
    let host = match args.port {
        Some(port) if port != SSH_PORT => format!("[{}]:{port}", args.host),
        _ => args.host,
    };
    output.show(&key, |out| writeln!(out, "{host} {}", key.public_key))?;
    Ok(ExitCode::SUCCESS)
}

async fn forget(
    client: &Client,
    node: NodeId,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request = IdempotentRequest {
        request_id: request.announce("worker loss", output),
    };
    let lost: LostWorker = client
        .post(&route::cluster_node_forget(node), &request)
        .await?;
    output.describe(&lost)?;
    Ok(ExitCode::SUCCESS)
}

async fn fence_proxy(client: &Client, args: FenceArgs, output: Output) -> Result<ExitCode> {
    let request = FenceRequest {
        expected_sha256: args.expected_sha256,
        evidence: args.evidence,
    };
    let path = route::cluster_node_fence_proxy(args.node);
    let receipt: FenceReceipt = client.post(&path, &request).await?;
    output.describe(&receipt)?;
    Ok(ExitCode::SUCCESS)
}

async fn replace_peer(
    client: &Client,
    expected: PeerId,
    proof: &Path,
    output: Output,
) -> Result<ExitCode> {
    let binding: BindRequest = serde_json::from_slice(&fs::read(proof)?)
        .map_err(|error| Error::invalid("invalid peer proof").with_source(error))?;
    let request = ReplaceRequest { expected, binding };
    let binding: Binding = client.post(route::CLUSTER_PEER_REPLACE, &request).await?;
    output.describe(&binding)?;
    Ok(ExitCode::SUCCESS)
}

async fn resume(
    client: &Client,
    node: NodeId,
    request: RequestArgs,
    output: Output,
) -> Result<ExitCode> {
    let request_id = request.announce("node scheduling", output);
    let path = route::cluster_node_resume(node);
    let drain: Drain = client
        .post(&path, &IdempotentRequest { request_id })
        .await?;
    output.describe(&drain)?;
    // Another request replaced this one, which is a conflict.
    Ok(if superseded(&drain, request_id, output) {
        ExitCode::from(api::exit_code(Category::Conflict))
    } else {
        ExitCode::SUCCESS
    })
}

async fn init(client: &Client, args: InitArgs, output: Output) -> Result<ExitCode> {
    let libp2p = match args.peer_config {
        Some(path) => Some(peer::profile(&path).await?),
        None => None,
    };
    let control_transport = args.control_transport.unwrap_or_else(|| {
        if libp2p.is_some() {
            ControlTransport::Libp2p
        } else {
            ControlTransport::Tcp
        }
    });
    let request = InitRequest {
        endpoint: args.endpoint,
        libp2p,
        control_transport,
        api_listen: args.api_listen,
    };
    let info: Info = client.post(route::CLUSTER, &request).await?;
    output.describe(&info)?;
    Ok(ExitCode::SUCCESS)
}

async fn token(client: &Client, args: TokenArgs, output: Output) -> Result<ExitCode> {
    let seconds = parse::seconds(args.ttl, "--ttl", 1..=MAX_TOKEN_TTL_SECONDS)?;
    let request = TokenRequest {
        role: args.role,
        ttl_seconds: to_u32(seconds, "--ttl")?,
    };
    let file = JsonFile::create(&args.file)?;
    let grant: Grant = client.post(route::CLUSTER_TOKENS, &request).await?;
    file.publish(&grant)?;
    output.show(&Written { path: &args.file }, |out| {
        writeln!(out, "enrollment file written: {}", args.file.display())
    })?;
    Ok(ExitCode::SUCCESS)
}

async fn recover(client: &Client, args: RecoverArgs, output: Output) -> Result<ExitCode> {
    let request: RecoveryRequest = private_read(&args.request)?;
    if request.node != args.node {
        return Err(Error::invalid(
            "recovery request does not match the selected node",
        ));
    }

    let file = JsonFile::create(&args.file)?;
    let certificate: RecoveryCertificate = client.post(route::CLUSTER_RECOVER, &request).await?;
    file.publish(&certificate)?;
    output.show(&Written { path: &args.file }, |out| {
        writeln!(out, "recovery certificate written: {}", args.file.display())
    })?;
    Ok(ExitCode::SUCCESS)
}

// A later drain or resume replaces this request's scheduling policy.
fn superseded(drain: &Drain, request: RequestId, output: Output) -> bool {
    let superseded = drain
        .policy
        .as_ref()
        .is_none_or(|policy| policy.request_id != request);
    if superseded {
        output.progress(format_args!(
            "request {request} was superseded by a later scheduling change"
        ));
    }
    superseded
}

async fn drain(client: &Client, args: DrainArgs, output: Output) -> Result<ExitCode> {
    parse::seconds(args.timeout, "--timeout", 1..=MAX_DRAIN_TIMEOUT_SECONDS)?;
    let request = DrainRequest {
        request_id: args.request.announce("node drain", output),
        timeout_ms: millis(args.timeout),
    };
    let node = args.node;
    let path = route::cluster_node_drain(node);
    let mut drain: Drain = client.post(&path, &request).await?;
    loop {
        let superseded = superseded(&drain, request.request_id, output);
        if superseded || args.detach || drain.phase != Phase::Draining {
            output.show(&drain, |out| blockers(out, node, &drain))?;
            let failed = superseded || !args.detach && drain.phase != Phase::Drained;
            return Ok(if failed {
                ExitCode::from(api::exit_code(Category::Conflict))
            } else {
                ExitCode::SUCCESS
            });
        }

        time::sleep(DRAIN_INTERVAL).await;
        drain = client.get(&path).await?;
    }
}

fn blockers(out: &mut impl Write, node: NodeId, drain: &Drain) -> io::Result<()> {
    writeln!(out, "{node}: {}", drain.phase)?;
    for blocker in &drain.blockers {
        let reason = match blocker {
            Blocker::DirectInstance { instance } => {
                format!("instance {instance} requires operator action")
            }
            Blocker::Asleep { instance } => format!(
                "sandbox {instance} sleeps here, and no other worker could take it; its memory needs the same CPU, kernel, and Firecracker, or `capsid stop` gives it up"
            ),
            Blocker::Pinned { instance } => format!(
                "instance {instance} is pinned to this worker; move it with `capsid move --node`, or remove it"
            ),
            Blocker::RemovingInstance { instance } => {
                format!("instance {instance} is waiting for worker removal proof")
            }
            Blocker::Moving { instance } => {
                format!("sandbox {instance} is moving to another worker")
            }
            Blocker::Lease { instance } => {
                format!("pool member {instance} is claimed until its lease ends")
            }
            Blocker::Call { instance } => {
                format!("sandbox {instance} is finishing a function call")
            }
            Blocker::Job {
                instance,
                active: true,
            } => format!("job instance {instance} is still active"),
            Blocker::Job { instance, .. } => {
                format!("completed or uncertain job instance {instance} requires operator action")
            }
            Blocker::Volume { volume } => format!("volume {volume} remains on this node"),
            Blocker::MovingVolume { volume } => {
                format!("volume {volume} is moving to another worker")
            }
            Blocker::PendingRun { request } => {
                format!("run request {request} remains assigned to this node")
            }
            Blocker::Ledger { name, reason, .. } => format!("ledger {name}: {reason}"),
            Blocker::Edge {
                address,
                connections,
                reason,
                ..
            } => format!("shared address {address}, {connections} connections: {reason}"),
            Blocker::Budget {
                workload,
                instance,
                reason,
            }
            | Blocker::Service {
                workload,
                instance,
                reason,
                ..
            } => format!("service {workload}, instance {instance}: {reason}"),
        };
        writeln!(out, "{reason}")?;
    }
    Ok(())
}

fn controllers(out: &mut impl Write, status: &ControllerStatus) -> io::Result<()> {
    let show = |value: Option<u64>| value.map_or_else(|| "-".to_owned(), |value| value.to_string());
    writeln!(
        out,
        "MEMBER\tROLE\tTERM\tLEADER\tVOTERS\tLEARNERS\tLOG\tAPPLIED\tSNAPSHOT"
    )?;
    writeln!(
        out,
        "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        status.member,
        status.role,
        status.term,
        show(status.leader),
        members(&status.voters),
        members(&status.learners),
        show(status.last_log),
        show(status.applied),
        show(status.snapshot),
    )
}

fn members(ids: &[u64]) -> String {
    if ids.is_empty() {
        return "-".to_owned();
    }

    ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",")
}

fn list_nodes(out: &mut impl Write, nodes: &[Node]) -> io::Result<()> {
    writeln!(
        out,
        "NODE\tSTATE\tSCHEDULING\tARCH\tMODE\tCPUS\tCHECKPOINTS\tLABELS\tTAINTS"
    )?;
    for node in nodes {
        let state = match node.availability {
            _ if node.lost => "lost",
            Availability::NeverConnected => "never_connected",
            Availability::Online => "online",
            Availability::Offline => "offline",
            Availability::Revoked => "revoked",
        };
        let (arch, mode, cpus, checkpoints) = node.report.as_ref().map_or_else(
            || {
                (
                    "-".to_owned(),
                    "-".to_owned(),
                    "-".to_owned(),
                    "-".to_owned(),
                )
            },
            |report| {
                let capacity = &report.capacity;
                let used = capacity
                    .checkpoint_total_bytes
                    .saturating_sub(capacity.checkpoint_free_bytes);
                (
                    report.architecture.clone(),
                    report.mode.to_string(),
                    capacity.logical_cpus.to_string(),
                    format!(
                        "{}/{}GiB",
                        used.div_ceil(GIB),
                        capacity.checkpoint_total_bytes / GIB
                    ),
                )
            },
        );
        let scheduling = node
            .report
            .as_ref()
            .and_then(|report| report.scheduling.as_ref());
        let pairs = |labels: Option<&Labels>| match labels {
            Some(labels) if !labels.is_empty() => labels.to_string(),
            _ => "-".to_owned(),
        };
        writeln!(
            out,
            "{}\t{}\t{}\t{arch}\t{mode}\t{cpus}\t{checkpoints}\t{}\t{}",
            node.id,
            state,
            if node.draining { "disabled" } else { "enabled" },
            pairs(scheduling.map(|scheduling| &scheduling.labels)),
            pairs(scheduling.map(|scheduling| &scheduling.taints)),
        )?;
    }
    Ok(())
}
