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
use capsid_error::{Error, Result};
use capsid_identity::{ControlTransport, Info, private_read};
use capsid_model::{
    IdempotentRequest, NodeId, RequestId,
    api::{Revocation, route},
    cluster::{Endpoint, Labels, Role},
    drain::{Blocker, DrainRequest, Inspection as Drain, Phase},
    failure::LostWorker,
};
use capsid_p2p::PeerId;
use capsid_protocol::ContentDigest;
use capsid_proxy::{FenceReceipt, FenceRequest, Ownership};
use clap::Subcommand;
use serde::Serialize;

use crate::{
    cli::{RequestArgs, Scope},
    output::{self, JsonFile},
    peer, snapshot,
};

const DRAIN_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Serialize)]
struct Written<'a> {
    path: &'a Path,
}

#[derive(Subcommand)]
pub(crate) enum Command {
    // Snapshots of the controllers' state for backups, and restores from them.
    #[command(subcommand)]
    Snapshot(snapshot::Command),

    Init {
        #[arg(long)]
        endpoint: Endpoint,

        #[arg(long)]
        peer_config: Option<PathBuf>,

        #[arg(long)]
        control_transport: Option<ControlTransport>,

        // The network API address to record for this controller; the
        // daemon's `--api-listen` is used when this is absent.
        #[arg(long)]
        api_listen: Option<SocketAddr>,
    },

    Inspect,

    Networking,

    Controllers,

    ControllerRemove {
        member: u64,
    },

    Relays,

    Peers,

    ReplacePeer {
        #[arg(long)]
        expected: PeerId,

        #[arg(long)]
        proof: PathBuf,
    },

    Nodes,

    Token {
        #[arg(long)]
        output: PathBuf,

        #[arg(long, default_value = "worker")]
        role: Role,

        #[arg(long, default_value = "900", value_parser = clap::value_parser!(u32).range(1..=3600))]
        ttl_seconds: u32,
    },

    Revoke {
        node: NodeId,
    },

    // Declares a worker gone for good: it is revoked, its executions count
    // as failed, and its volumes as lost, so that sandboxes, services, and
    // jobs can come back elsewhere.
    Forget {
        node: NodeId,

        #[command(flatten)]
        request: RequestArgs,
    },

    ProxyOwnership {
        node: NodeId,
    },

    FenceProxy {
        node: NodeId,

        #[arg(long)]
        expected_sha256: ContentDigest,

        #[arg(long)]
        evidence: String,
    },

    Drain {
        node: NodeId,

        #[arg(long, default_value = "300", value_parser = clap::value_parser!(u32).range(1..=86400))]
        timeout_seconds: u32,

        #[command(flatten)]
        request: RequestArgs,

        #[arg(short = 'd', long)]
        detach: bool,
    },

    Resume {
        node: NodeId,

        #[command(flatten)]
        request: RequestArgs,
    },

    DrainStatus {
        node: NodeId,
    },

    Recover {
        node: NodeId,

        #[arg(long)]
        request: PathBuf,

        #[arg(long)]
        output: PathBuf,
    },
}

impl Command {
    pub(crate) fn scope(&self) -> Scope {
        match self {
            Self::Snapshot(command) if command.offline() => Scope::Host,
            _ => Scope::Daemon,
        }
    }
}

pub(crate) async fn run(command: Command, client: &Client, json: bool) -> Result<ExitCode> {
    match command {
        Command::Snapshot(snapshot::Command::Save { file }) => {
            return snapshot::save(client, &file, json).await;
        }
        Command::Snapshot(command) => return snapshot::run_offline(command, json),
        Command::Controllers => {
            let status: ControllerStatus = client.get(route::CLUSTER_CONTROLLERS).await?;
            output::show(json, &status, |out| controllers(out, &status))?;
        }
        Command::ControllerRemove { member } => {
            let path = route::cluster_controller_remove(member);
            let status: ControllerStatus = client.post(&path, &()).await?;
            output::describe(json, &status)?;
        }
        Command::Networking => {
            // The networking report embeds the peer runtime's own inspection,
            // which the command relays without interpreting.
            let report: serde_json::Value = client.get(route::CLUSTER_NETWORKING).await?;
            output::describe(json, &report)?;
        }
        Command::Peers => {
            let bindings: Vec<Binding> = client.get(route::CLUSTER_PEERS).await?;
            output::describe(json, &bindings)?;
        }
        Command::ReplacePeer { expected, proof } => {
            replace_peer(client, expected, proof, json).await?
        }
        Command::Init {
            endpoint,
            peer_config,
            control_transport,
            api_listen,
        } => {
            init(
                client,
                endpoint,
                peer_config,
                control_transport,
                api_listen,
                json,
            )
            .await?
        }
        Command::Relays => {
            let relays: Vec<relay::Inspection> = client.get(route::CLUSTER_RELAYS).await?;
            output::describe(json, &relays)?;
        }
        Command::Inspect => {
            let info: Info = client.get(route::CLUSTER).await?;
            output::describe(json, &info)?;
        }
        Command::Nodes => {
            let nodes: Vec<Node> = client.get(route::CLUSTER_NODES).await?;
            output::show(json, &nodes, |out| list_nodes(out, &nodes))?;
        }
        Command::Token {
            output,
            role,
            ttl_seconds,
        } => token(client, &output, role, ttl_seconds, json).await?,
        Command::ProxyOwnership { node } => {
            let path = route::cluster_node_proxy_ownership(node);
            let ownership: Ownership = client.get(&path).await?;
            output::describe(json, &ownership)?;
        }
        Command::FenceProxy {
            node,
            expected_sha256,
            evidence,
        } => fence_proxy(client, node, expected_sha256, evidence, json).await?,
        Command::Revoke { node } => {
            let path = route::cluster_node_revoke(node);
            let revocation: Revocation = client.post(&path, &()).await?;
            output::describe(json, &revocation)?;
        }
        Command::Forget { node, request } => {
            let request = IdempotentRequest {
                request_id: request.announce("worker loss", json),
            };
            let lost: LostWorker = client
                .post(&route::cluster_node_forget(node), &request)
                .await?;
            output::describe(json, &lost)?;
        }
        Command::DrainStatus { node } => {
            let drain: Drain = client.get(&route::cluster_node_drain(node)).await?;
            output::describe(json, &drain)?;
        }
        Command::Resume { node, request } => return resume(client, node, request, json).await,
        Command::Drain {
            node,
            timeout_seconds,
            request,
            detach,
        } => {
            let request = DrainRequest {
                request_id: request.announce("node drain", json),
                timeout_ms: u64::from(timeout_seconds) * 1000,
            };
            return drain(client, node, request, detach, json).await;
        }
        Command::Recover {
            node,
            request,
            output,
        } => recover(client, node, &request, &output, json).await?,
    }
    Ok(ExitCode::SUCCESS)
}

async fn fence_proxy(
    client: &Client,
    node: NodeId,
    expected_sha256: ContentDigest,
    evidence: String,
    json: bool,
) -> Result<()> {
    let request = FenceRequest {
        expected_sha256,
        evidence,
    };
    let path = route::cluster_node_fence_proxy(node);
    let receipt: FenceReceipt = client.post(&path, &request).await?;
    output::describe(json, &receipt)?;
    Ok(())
}

async fn replace_peer(client: &Client, expected: PeerId, proof: PathBuf, json: bool) -> Result<()> {
    let binding: BindRequest = serde_json::from_slice(&fs::read(proof)?)
        .map_err(|error| Error::invalid("invalid peer proof").with_source(error))?;
    let request = ReplaceRequest { expected, binding };
    let binding: Binding = client.post(route::CLUSTER_PEER_REPLACE, &request).await?;
    output::describe(json, &binding)?;
    Ok(())
}

async fn resume(
    client: &Client,
    node: NodeId,
    request: RequestArgs,
    json: bool,
) -> Result<ExitCode> {
    let request_id = request.announce("node scheduling", json);
    let path = route::cluster_node_resume(node);
    let drain: Drain = client
        .post(&path, &IdempotentRequest { request_id })
        .await?;
    output::describe(json, &drain)?;
    Ok(if superseded(&drain, request_id, json) {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}

async fn init(
    client: &Client,
    endpoint: Endpoint,
    peer_config: Option<PathBuf>,
    control_transport: Option<ControlTransport>,
    api_listen: Option<SocketAddr>,
    json: bool,
) -> Result<()> {
    let libp2p = match peer_config {
        Some(path) => Some(peer::profile(&path).await?),
        None => None,
    };
    let control_transport = control_transport.unwrap_or(if libp2p.is_some() {
        ControlTransport::Libp2p
    } else {
        ControlTransport::Tcp
    });
    let request = InitRequest {
        endpoint,
        libp2p,
        control_transport,
        api_listen,
    };
    let info: Info = client.post(route::CLUSTER, &request).await?;
    output::describe(json, &info)?;
    Ok(())
}

async fn token(
    client: &Client,
    output: &Path,
    role: Role,
    ttl_seconds: u32,
    json: bool,
) -> Result<()> {
    let file = JsonFile::create(output)?;
    let grant: Grant = client
        .post(route::CLUSTER_TOKENS, &TokenRequest { role, ttl_seconds })
        .await?;
    file.publish(&grant)?;
    output::show(json, &Written { path: output }, |out| {
        writeln!(out, "enrollment file written: {}", output.display())
    })?;
    Ok(())
}

async fn recover(
    client: &Client,
    node: NodeId,
    request: &Path,
    output: &Path,
    json: bool,
) -> Result<()> {
    let request: RecoveryRequest = private_read(request)?;
    if request.node != node {
        return Err(Error::invalid(
            "recovery request does not match the selected node",
        ));
    }

    let file = JsonFile::create(output)?;
    let certificate: RecoveryCertificate = client.post(route::CLUSTER_RECOVER, &request).await?;
    file.publish(&certificate)?;
    output::show(json, &Written { path: output }, |out| {
        writeln!(out, "recovery certificate written: {}", output.display())
    })?;
    Ok(())
}

// A later drain or resume replaces this request's scheduling policy.
fn superseded(drain: &Drain, request: RequestId, json: bool) -> bool {
    let superseded = drain
        .policy
        .as_ref()
        .is_none_or(|policy| policy.request_id != request);
    if superseded && !json {
        eprintln!("request {request} was superseded by a later scheduling change");
    }
    superseded
}

async fn drain(
    client: &Client,
    node: NodeId,
    request: DrainRequest,
    detach: bool,
    json: bool,
) -> Result<ExitCode> {
    let path = route::cluster_node_drain(node);
    let mut drain: Drain = client.post(&path, &request).await?;
    loop {
        let superseded = superseded(&drain, request.request_id, json);
        if superseded || detach || drain.phase != Phase::Draining {
            output::show(json, &drain, |out| blockers(out, node, &drain))?;
            let failed = superseded || !detach && drain.phase != Phase::Drained;
            return Ok(if failed {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            });
        }

        tokio::time::sleep(DRAIN_INTERVAL).await;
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
            Blocker::RemovingInstance { instance } => {
                format!("instance {instance} is waiting for worker removal proof")
            }
            Blocker::Moving { instance } => {
                format!("sandbox {instance} is moving to another worker")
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
    let show = |value: Option<u64>| value.map_or("-".to_owned(), |value| value.to_string());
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
    writeln!(out, "NODE\tSTATE\tSCHEDULING\tARCH\tCPUS\tLABELS\tTAINTS")?;
    for node in nodes {
        let state = match node.availability {
            _ if node.lost => "lost",
            Availability::NeverConnected => "never_connected",
            Availability::Online => "online",
            Availability::Offline => "offline",
            Availability::Revoked => "revoked",
        };
        let (arch, cpus) = node.report.as_ref().map_or_else(
            || ("-".to_owned(), "-".to_owned()),
            |report| {
                (
                    report.architecture.clone(),
                    report.capacity.logical_cpus.to_string(),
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
            "{}\t{}\t{}\t{arch}\t{cpus}\t{}\t{}",
            node.id,
            state,
            if node.draining { "disabled" } else { "enabled" },
            pairs(scheduling.map(|scheduling| &scheduling.labels)),
            pairs(scheduling.map(|scheduling| &scheduling.taints)),
        )?;
    }
    Ok(())
}
