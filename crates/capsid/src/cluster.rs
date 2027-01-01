use std::{
    collections::BTreeMap,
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
    TokenRequest, sessions::Node,
};
use capsid_cluster_registry::relay;
use capsid_core::{Category, millis, units::GIB};
use capsid_error::{Error, Result};
use capsid_identity::{ControlTransport, Info, private_read};
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    api::{self, Revocation, SshHostKey, route},
    cluster::{Endpoint, Labels, MarkRequest, Marks, Role},
    drain::{Blocker, DrainRequest, Inspection as Drain, Phase},
    failure::{ForgetPreview, LostWorker},
    time::UnixMillis,
};
use capsid_p2p::PeerId;
use capsid_placement::node::Capacity;
use capsid_protocol::ContentDigest;
use capsid_proxy::routes::fencing::{FenceReceipt, FenceRequest, Ownership};
use clap::{Args, Subcommand};
use serde::{Serialize, de::DeserializeOwned};
use tokio::time;

use crate::{
    address,
    cli::{ConfirmArgs, RequestArgs, Scope, parse},
    cluster_backup, cluster_up,
    output::{JsonFile, Output, Table, elapsed, joined, or_dash},
    peer, rebuild, session,
    sign_in::known_host,
    snapshot,
};

const DRAIN_INTERVAL: Duration = Duration::from_millis(250);

const MAX_TOKEN_TTL_SECONDS: u64 = 3600;

const MAX_DRAIN_TIMEOUT_SECONDS: u64 = 86_400;

#[derive(Subcommand)]
pub(crate) enum Command {
    #[command(
        subcommand,
        about = "Snapshots of the controllers' state for backups, and restores from them"
    )]
    Snapshot(snapshot::Command),

    #[command(
        about = "Make this host's stopped controller the only one of its cluster, with everything it has, when the others are gone for good"
    )]
    Rebuild(rebuild::RebuildArgs),

    #[command(
        about = "Install and configure hosts to match a cluster file, over your own ssh: install the release, start or join the cluster, and add a context for you"
    )]
    Up(cluster_up::UpArgs),

    #[command(about = "Stop the cluster of a cluster file, or take one host out of it")]
    Down(cluster_up::DownArgs),

    #[command(flatten)]
    Daemon(DaemonCommand),
}

#[derive(Subcommand)]
pub(crate) enum DaemonCommand {
    #[command(about = "Open this controller to other hosts")]
    Init(InitArgs),

    #[command(about = "Show the cluster's ID, CA certificate, and controllers")]
    Inspect,

    #[command(about = "Show the controller's peer networking")]
    Networking,

    #[command(about = "List the controllers with their place in the replicated log")]
    Controllers,

    #[command(about = "Remove a controller from the cluster, by its member number")]
    ControllerRemove { member: u64 },

    #[command(about = "List the relays that proxies run")]
    Relays,

    #[command(subcommand, about = "Backups of the cluster in an S3 bucket")]
    Backup(cluster_backup::Command),

    #[command(subcommand, about = "Addresses that several edges serve")]
    Address(address::Command),

    #[command(about = "Show the SSH gateway's host key as a line of OpenSSH's known_hosts")]
    SshHostKey(SshHostKeyArgs),

    #[command(about = "List the peer identities bound to members")]
    Peers,

    #[command(
        about = "Bind a member to a new peer identity, from the proof `capsid node peer-proof` prints"
    )]
    ReplacePeer {
        #[arg(long, help = "The peer identity the member has now")]
        expected: PeerId,

        #[arg(long, help = "The file with the new identity's proof")]
        proof: PathBuf,
    },

    #[command(about = "List the workers and proxies")]
    Nodes,

    #[command(
        about = "Set labels of a worker, which placement rules can name, or remove them; what runs there stays, except replicas of system workloads"
    )]
    Label(MarkArgs),

    #[command(
        about = "Set taints of a worker, so that only instances that tolerate them are placed there, or remove them; what runs there stays, except replicas of system workloads"
    )]
    Taint(MarkArgs),

    #[command(about = "Write an enrollment file with which one host may join")]
    Token(TokenArgs),

    #[command(about = "Cut a member off at once")]
    Revoke { node: NodeId },

    #[command(
        about = "Declare a worker gone for good: it is revoked, its executions count as failed, and its volumes as lost, so that sandboxes, services, and jobs can come back elsewhere"
    )]
    Forget {
        node: NodeId,

        #[command(flatten)]
        confirm: ConfirmArgs,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(
        about = "Show which service's listeners a proxy holds, and the digest `capsid cluster fence-proxy` takes"
    )]
    ProxyOwnership { node: NodeId },

    #[command(
        about = "Revoke a proxy whose host you stopped, so that its listeners count as released"
    )]
    FenceProxy(FenceArgs),

    #[command(about = "Move a worker's work elsewhere and place nothing new there")]
    Drain(DrainArgs),

    #[command(about = "Place work on a drained worker again")]
    Resume {
        node: NodeId,

        #[command(flatten)]
        request: RequestArgs,
    },

    #[command(about = "Show how far a worker's drain is")]
    DrainStatus { node: NodeId },

    #[command(
        about = "Certify a member whose certificate expired, from the file `capsid node recovery-request` wrote"
    )]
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
    #[arg(
        long,
        help = "The private address and port where other hosts reach this controller"
    )]
    endpoint: Endpoint,

    #[arg(long, help = "The file that sets the controller's peer networking")]
    peer_config: Option<PathBuf>,

    #[arg(
        long,
        help = "How members reach the controllers; libp2p with --peer-config, and else TCP"
    )]
    control_transport: Option<ControlTransport>,

    #[arg(
        long,
        help = "The network API address to record for this controller; the daemon's `--api-listen` is used when this is absent"
    )]
    api_listen: Option<SocketAddr>,

    #[arg(
        long,
        conflicts_with = "api_listen",
        help = "Forget the network API address that the cluster has for this controller"
    )]
    no_api: bool,
}

#[derive(Args)]
pub(crate) struct TokenArgs {
    #[arg(long = "output", help = "The file to write")]
    file: PathBuf,

    #[arg(long, default_value = "worker", help = "What the host joins as")]
    role: Role,

    #[arg(
        long,
        default_value = "15m",
        value_parser = parse::duration,
        help = "How long the enrollment token stays valid, from 1s to 1h"
    )]
    ttl: Duration,

    #[arg(
        long = "label",
        value_parser = parse::label,
        value_name = "KEY=VALUE",
        help = "A label for the host's worker, which placement rules can name; repeat for several"
    )]
    labels: Vec<(String, String)>,

    #[arg(
        long = "taint",
        value_parser = parse::label,
        value_name = "KEY=VALUE",
        help = "A taint for the host's worker, which takes only instances that tolerate all of them; repeat for several"
    )]
    taints: Vec<(String, String)>,
}

#[derive(Args)]
pub(crate) struct MarkArgs {
    node: NodeId,

    #[arg(
        required = true,
        value_parser = parse::mark,
        value_name = "CHANGE",
        help = "KEY=VALUE sets it, and KEY- removes it; repeat for several"
    )]
    changes: Vec<(String, Option<String>)>,
}

#[derive(Args)]
pub(crate) struct FenceArgs {
    node: NodeId,

    #[arg(long, help = "The digest `capsid cluster proxy-ownership` shows")]
    expected_sha256: ContentDigest,

    #[arg(
        long,
        help = "How you know that the proxy's host stopped, for the record"
    )]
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

    #[arg(short = 'd', long, help = "Return without waiting for the drain")]
    detach: bool,

    #[command(flatten)]
    request: RequestArgs,
}

#[derive(Args)]
pub(crate) struct RecoverArgs {
    node: NodeId,

    #[arg(long, help = "The file `capsid node recovery-request` wrote")]
    request: PathBuf,

    #[arg(long = "output", help = "The file to write")]
    file: PathBuf,
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Snapshot(command) => command.scope(),
            Self::Rebuild(_) | Self::Up(_) | Self::Down(_) => Scope::Host,
            Self::Daemon(_) => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(
    command: Command,
    target: session::Target<'_>,
    output: Output,
) -> Result<ExitCode> {
    match command {
        Command::Snapshot(command) => snapshot::run(command, target, output).await,
        Command::Rebuild(args) => rebuild::run(args, output),
        Command::Up(args) => cluster_up::up(args, output).await,
        Command::Down(args) => cluster_up::down(args, output).await,
        Command::Daemon(command) => {
            session::run(target, async |client| remote(client, command, output).await).await
        }
    }
}

async fn remote(client: &Client, command: DaemonCommand, output: Output) -> Result<ExitCode> {
    match command {
        DaemonCommand::Init(args) => init(client, args, output).await,
        DaemonCommand::Inspect => describe::<Info>(client, route::CLUSTER, output).await,
        // The networking report embeds the peer runtime's own inspection,
        // which the command relays without interpreting.
        DaemonCommand::Networking => {
            describe::<serde_json::Value>(client, route::CLUSTER_NETWORKING, output).await
        }
        DaemonCommand::Controllers => {
            let status: ControllerStatus = client.get(route::CLUSTER_CONTROLLERS).await?;
            output.table(&status, controllers(&status))?;
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::ControllerRemove { member } => {
            let status: ControllerStatus = client
                .post_empty(&route::cluster_controller_remove(member))
                .await?;
            output.describe(&status)?;
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::Relays => {
            describe::<Vec<relay::Inspection>>(client, route::CLUSTER_RELAYS, output).await
        }
        DaemonCommand::Backup(command) => cluster_backup::run(command, client, output).await,
        DaemonCommand::Address(command) => address::run(command, client, output).await,
        DaemonCommand::SshHostKey(args) => ssh_host_key(client, args, output).await,
        DaemonCommand::Peers => {
            describe::<Vec<Binding>>(client, route::CLUSTER_PEERS, output).await
        }
        DaemonCommand::ReplacePeer { expected, proof } => {
            replace_peer(client, expected, &proof, output).await
        }
        DaemonCommand::Nodes => {
            let nodes: Vec<Node> = client.get(route::CLUSTER_NODES).await?;
            output.table(&nodes, list_nodes(&nodes))?;
            let status: ControllerStatus = client.get(route::CLUSTER_CONTROLLERS).await?;
            if let Some(since) = status.held_since {
                output.progress(format_args!(
                    "the controllers were restored {} ago; hosts keep what the restored state doesn't have until you run `capsid cluster snapshot accept`",
                    elapsed(since, UnixMillis::now())
                ));
            }
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::Label(MarkArgs { node, changes }) => {
            let request = MarkRequest {
                labels: unique(changes)?,
                ..MarkRequest::default()
            };
            mark(client, node, &request, output).await
        }
        DaemonCommand::Taint(MarkArgs { node, changes }) => {
            let request = MarkRequest {
                taints: unique(changes)?,
                ..MarkRequest::default()
            };
            mark(client, node, &request, output).await
        }
        DaemonCommand::Token(args) => token(client, args, output).await,
        DaemonCommand::Revoke { node } => {
            let revocation: Revocation =
                client.post_empty(&route::cluster_node_revoke(node)).await?;
            output.describe(&revocation)?;
            Ok(ExitCode::SUCCESS)
        }
        DaemonCommand::Forget {
            node,
            confirm,
            request,
        } => {
            if !confirm.given() {
                let preview: ForgetPreview = client.get(&route::cluster_node_forget(node)).await?;
                output.describe(&preview)?;
            }

            confirm.require("what only this worker has")?;
            forget(client, node, request, output).await
        }
        DaemonCommand::ProxyOwnership { node } => {
            let path = route::cluster_node_proxy_ownership(node);
            describe::<Ownership>(client, &path, output).await
        }
        DaemonCommand::FenceProxy(args) => fence_proxy(client, args, output).await,
        DaemonCommand::Drain(args) => drain(client, args, output).await,
        DaemonCommand::Resume { node, request } => resume(client, node, request, output).await,
        DaemonCommand::DrainStatus { node } => {
            describe::<Drain>(client, &route::cluster_node_drain(node), output).await
        }
        DaemonCommand::Recover(args) => recover(client, args, output).await,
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
    let host = known_host(&args.host, args.port);
    output.line(&key, format_args!("{host} {}", key.public_key))?;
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
        no_api: args.no_api,
    };
    let info: Info = client.post(route::CLUSTER, &request).await?;
    output.describe(&info)?;
    Ok(ExitCode::SUCCESS)
}

async fn token(client: &Client, args: TokenArgs, output: Output) -> Result<ExitCode> {
    parse::seconds(args.ttl, "--ttl", 1..=MAX_TOKEN_TTL_SECONDS)?;
    let request = TokenRequest {
        role: args.role,
        ttl_ms: millis(args.ttl),
        marks: Marks {
            labels: Labels::from_pairs(args.labels)?,
            taints: Labels::from_pairs(args.taints)?,
        },
    };
    let file = JsonFile::create(&args.file)?;
    let grant: Grant = client.post(route::CLUSTER_TOKENS, &request).await?;
    file.publish(&grant)?;
    output.written("enrollment file", &args.file)?;
    Ok(ExitCode::SUCCESS)
}

fn unique(changes: Vec<(String, Option<String>)>) -> Result<BTreeMap<String, Option<String>>> {
    let mut unique = BTreeMap::new();
    for (key, value) in changes {
        if unique.contains_key(&key) {
            return Err(Error::invalid(format!("{key} is given twice")));
        }

        unique.insert(key, value);
    }
    Ok(unique)
}

async fn mark(
    client: &Client,
    node: NodeId,
    request: &MarkRequest,
    output: Output,
) -> Result<ExitCode> {
    let marks: Marks = client
        .post(&route::cluster_node_marks(node), request)
        .await?;
    output.describe(&marks)?;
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
    output.written("recovery certificate", &args.file)?;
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
                "sandbox {instance} sleeps here, and no other worker could take it; `capsid moves` says why, and `capsid stop` gives its memory up"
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
            Blocker::PendingRun { request_id } => {
                format!("run request {request_id} remains assigned to this node")
            }
            Blocker::Ledger { name, reason, .. } => format!("ledger {name}: {reason}"),
            Blocker::Objects {
                blobs,
                bytes,
                alone: true,
            } => format!(
                "objects of buckets, {blobs} files with {bytes} bytes, are here, and no other worker can hold them"
            ),
            Blocker::Objects { blobs, bytes, .. } => format!(
                "objects of buckets, {blobs} files with {bytes} bytes, are being copied to other workers"
            ),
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

fn controllers(status: &ControllerStatus) -> Table {
    let mut table =
        Table::new("MEMBER\tROLE\tTERM\tLEADER\tVOTERS\tLEARNERS\tLOG\tAPPLIED\tSNAPSHOT\tRESTORE");
    table.row(format_args!(
        "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
        status.member,
        status.role,
        status.term,
        or_dash(status.leader),
        joined(&status.voters),
        joined(&status.learners),
        or_dash(status.last_log),
        or_dash(status.applied),
        or_dash(status.snapshot),
        or_dash(
            status
                .held_since
                .map(|since| format!("held {}", elapsed(since, UnixMillis::now())))
        ),
    ));
    table
}

fn list_nodes(nodes: &[Node]) -> Table {
    let mut table = Table::new(
        "NODE\tSTATE\tSCHEDULING\tARCH\tMODE\tCPUS\tRESERVED\tGRANTED\tCHECKPOINTS\tLABELS\tTAINTS",
    );
    for node in nodes {
        let report = node.report.as_ref();
        let pairs = |labels: &Labels| or_dash((!labels.is_empty()).then(|| labels.to_string()));
        table.row(format_args!(
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            node.id,
            if node.lost {
                "lost"
            } else if node.back_by.is_some() {
                "leaving"
            } else if node.awaited {
                "awaited"
            } else {
                node.availability.as_str()
            },
            if node.draining { "disabled" } else { "enabled" },
            or_dash(report.map(|report| &report.architecture)),
            or_dash(report.map(|report| report.mode)),
            or_dash(report.map(|report| report.capacity.logical_cpus)),
            or_dash(report.map(|report| reserved_memory(&report.capacity))),
            or_dash(report.map(|report| format!("{}MiB", report.capacity.memory_granted_mib))),
            or_dash(report.map(|report| checkpoint_storage(&report.capacity))),
            pairs(&node.marks.labels),
            pairs(&node.marks.taints),
        ));
    }
    table
}

fn reserved_memory(capacity: &Capacity) -> String {
    format!(
        "{}/{}MiB",
        capacity.memory_reserved_mib, capacity.memory_total_mib
    )
}

fn checkpoint_storage(capacity: &Capacity) -> String {
    let used = capacity
        .checkpoint_total_bytes
        .saturating_sub(capacity.checkpoint_free_bytes);
    format!(
        "{}/{}GiB",
        used.div_ceil(GIB),
        capacity.checkpoint_total_bytes / GIB
    )
}
