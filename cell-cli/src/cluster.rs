//! Administrator actions use the selected protected local or SSH daemon API.

use crate::{output::JsonFile, peer};
use cell::{
    client::Client,
    cluster::{ControlTransport, Endpoint, Grant, Info, InitRequest, Role, TokenRequest},
    domain::NodeId,
};
use clap::Subcommand;
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

#[derive(Subcommand)]
pub enum Commands {
    /// Promote the selected standalone node and listen on an explicit private address.
    Init {
        #[arg(long)]
        endpoint: Endpoint,
        /// Opt in to libp2p using an explicit host networking profile.
        #[arg(long)]
        peer_config: Option<PathBuf>,
        /// Select control independently of peer data (default: libp2p with a profile, otherwise tcp).
        #[arg(long)]
        control_transport: Option<ControlTransport>,
    },
    /// Show the cluster's public identity and private management endpoint.
    Inspect,
    /// Show controller transport selection, peer authority, and live networking diagnostics.
    Networking,
    /// Show the controller group: members, leader, term, and log position.
    Controllers {
        #[arg(long)]
        json: bool,
    },
    /// Remove a controller from the group through joint consensus. Run against
    /// the leader. The removed controller keeps a copy of the CA key.
    ControllerRemove { member: u64 },
    /// Inspect enrolled attachment relays and control availability.
    Relays,
    /// Inspect enrolled management peer bindings and their certificate expirations.
    Peers,
    /// Replace a retained peer key using an explicit expected identity and signed proof.
    ReplacePeer {
        #[arg(long)]
        expected: cell_p2p::PeerId,
        #[arg(long)]
        proof: PathBuf,
    },
    /// List enrolled nodes and their worker connection state.
    Nodes {
        #[arg(long)]
        json: bool,
    },
    /// Write a secret short-lived enrollment file for one worker or proxy.
    Token {
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "worker")]
        role: Role,
        #[arg(long,default_value="900",value_parser=clap::value_parser!(u32).range(1..=3600))]
        ttl_seconds: u32,
    },
    /// Deny all certificates and enrollment retries for one node.
    Revoke { node: NodeId },
    /// Inspect a proxy's retained route ownership and any external fencing receipt.
    ProxyOwnership { node: NodeId },
    /// Release inspected ownership after externally stopping the proxy and all relays.
    FenceProxy {
        node: NodeId,
        #[arg(long)]
        expected_sha256: String,
        /// Record the external action that stopped this proxy. Credential revocation is insufficient.
        #[arg(long)]
        evidence: String,
    },
    /// Disable new placement and replace stateless services. Retain jobs and data.
    Drain {
        node: NodeId,
        #[arg(long,default_value="300",value_parser=clap::value_parser!(u32).range(1..=86400))]
        timeout_seconds: u32,
        #[arg(long)]
        request_id: Option<cell::domain::RequestId>,
        #[arg(short = 'd', long)]
        detach: bool,
        #[arg(long)]
        json: bool,
    },
    /// Re-enable future placement without reverting accepted service replacements.
    Resume {
        node: NodeId,
        #[arg(long)]
        request_id: Option<cell::domain::RequestId>,
    },
    /// Show retained ownership and drain progress.
    DrainStatus { node: NodeId },
    /// Sign a retained request for an existing worker or proxy, retiring its old credentials.
    Recover {
        node: NodeId,
        #[arg(long)]
        request: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
}

pub async fn execute(client: &Client, command: Commands) -> io::Result<ExitCode> {
    match command {
        Commands::Controllers { json } => {
            let status: cell::controllers::Status = client.get("/v1/cluster/controllers").await?;
            if json {
                crate::print_json(&status)?;
            } else {
                let show =
                    |value: Option<u64>| value.map_or("-".to_owned(), |value| value.to_string());
                writeln!(
                    crate::output::stdout(),
                    "MEMBER\tROLE\tTERM\tLEADER\tVOTERS\tLEARNERS\tLOG\tAPPLIED\tSNAPSHOT"
                )?;
                writeln!(
                    crate::output::stdout(),
                    "{}\t{}\t{}\t{}\t{:?}\t{:?}\t{}\t{}\t{}",
                    status.member,
                    status.role,
                    status.term,
                    show(status.leader),
                    status.voters,
                    status.learners,
                    show(status.last_log),
                    show(status.applied),
                    show(status.snapshot),
                )?;
            }
        }
        Commands::ControllerRemove { member } => {
            let status: cell::controllers::Status = client
                .post(&format!("/v1/cluster/controllers/{member}/remove"), &())
                .await?;
            crate::print_json(&status)?;
        }
        Commands::Networking => crate::print_json(
            &client
                .get::<serde_json::Value>("/v1/cluster/networking")
                .await?,
        )?,
        Commands::Peers => crate::print_json(
            &client
                .get::<Vec<cell::cluster::peers::Binding>>("/v1/cluster/peers")
                .await?,
        )?,
        Commands::ReplacePeer { expected, proof } => {
            let binding: cell::cluster::peers::BindRequest =
                serde_json::from_slice(&std::fs::read(proof)?).map_err(io::Error::other)?;
            let request = cell::cluster::peers::ReplaceRequest { expected, binding };
            crate::print_json(
                &client
                    .post::<_, cell::cluster::peers::Binding>("/v1/cluster/peers/replace", &request)
                    .await?,
            )?;
        }
        Commands::Init {
            endpoint,
            peer_config,
            control_transport,
        } => {
            let libp2p = match peer_config {
                Some(path) => Some(peer::profile(&path).await?),
                None => None,
            };
            let control_transport = control_transport.unwrap_or(if libp2p.is_some() {
                ControlTransport::Libp2p
            } else {
                ControlTransport::Tcp
            });
            let info: Info = client
                .post(
                    "/v1/cluster",
                    &InitRequest {
                        endpoint,
                        libp2p,
                        control_transport,
                    },
                )
                .await?;
            crate::print_json(&info)?;
        }
        Commands::Relays => crate::print_json(
            &client
                .get::<Vec<cell::cluster::proxy::relay::Inspection>>("/v1/cluster/relays")
                .await?,
        )?,
        Commands::Inspect => crate::print_json(&client.get::<Info>("/v1/cluster").await?)?,
        Commands::Nodes { json } => {
            let nodes: Vec<cell::cluster::Node> = client.get("/v1/cluster/nodes").await?;
            if json {
                crate::print_json(&nodes)?;
            } else {
                writeln!(
                    crate::output::stdout(),
                    "NODE\tSTATE\tSCHEDULING\tARCH\tCPUS"
                )?;
                for node in nodes {
                    let state = match node.availability {
                        cell::cluster::Availability::NeverConnected => "never_connected",
                        cell::cluster::Availability::Online => "online",
                        cell::cluster::Availability::Offline => "offline",
                        cell::cluster::Availability::Revoked => "revoked",
                    };
                    let (arch, cpus) = node
                        .report
                        .as_ref()
                        .map_or(("-".to_owned(), "-".to_owned()), |v| {
                            (v.architecture.clone(), v.capacity.logical_cpus.to_string())
                        });
                    writeln!(
                        crate::output::stdout(),
                        "{}\t{}\t{}\t{}\t{}",
                        node.id,
                        state,
                        if node.draining { "disabled" } else { "enabled" },
                        arch,
                        cpus
                    )?;
                }
            }
        }
        Commands::Token {
            output,
            role,
            ttl_seconds,
        } => {
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&output)?;
            let result = async {
                let grant: Grant = client
                    .post("/v1/cluster/tokens", &TokenRequest { role, ttl_seconds })
                    .await?;
                serde_json::to_writer(&mut file, &grant).map_err(io::Error::other)?;
                file.write_all(b"\n")?;
                file.sync_all()?;
                let parent = output
                    .parent()
                    .filter(|v| !v.as_os_str().is_empty())
                    .unwrap_or(Path::new("."));
                File::open(parent)?.sync_all()?;
                Ok::<(), io::Error>(())
            }
            .await;
            if result.is_err() {
                let _ = std::fs::remove_file(&output);
            }
            result?;
            writeln!(
                crate::output::stdout(),
                "enrollment file written: {}",
                output.display()
            )?;
        }
        Commands::ProxyOwnership { node } => {
            crate::print_json(
                &client
                    .get::<cell::cluster::proxy::Ownership>(&format!(
                        "/v1/cluster/nodes/{node}/proxy-ownership"
                    ))
                    .await?,
            )?;
        }
        Commands::FenceProxy {
            node,
            expected_sha256,
            evidence,
        } => {
            crate::print_json(
                &client
                    .post::<_, cell::cluster::proxy::FenceReceipt>(
                        &format!("/v1/cluster/nodes/{node}/fence-proxy"),
                        &cell::cluster::proxy::FenceRequest {
                            expected_sha256,
                            evidence,
                        },
                    )
                    .await?,
            )?;
        }
        Commands::Revoke { node } => {
            let result: serde_json::Value = client
                .post(&format!("/v1/cluster/nodes/{node}/revoke"), &())
                .await?;
            crate::print_json(&result)?;
        }
        Commands::DrainStatus { node } => crate::print_json(
            &client
                .get::<cell::drain::Inspection>(&format!("/v1/cluster/nodes/{node}/drain"))
                .await?,
        )?,
        Commands::Resume { node, request_id } => {
            let request_id = request_id.unwrap_or_default();
            eprintln!("node scheduling request {request_id}");
            let value: cell::drain::Inspection = client
                .post(
                    &format!("/v1/cluster/nodes/{node}/resume"),
                    &cell::drain::ResumeRequest { request_id },
                )
                .await?;
            crate::print_json(&value)?;
            if value
                .policy
                .as_ref()
                .is_none_or(|p| p.request_id != request_id)
            {
                eprintln!("request {request_id} was superseded by a later scheduling change");
                return Ok(ExitCode::FAILURE);
            }
        }
        Commands::Drain {
            node,
            timeout_seconds,
            request_id,
            detach,
            json,
        } => {
            let request_id = request_id.unwrap_or_default();
            eprintln!("node drain request {request_id}");
            let path = format!("/v1/cluster/nodes/{node}/drain");
            let mut value: cell::drain::Inspection = client
                .post(
                    &path,
                    &cell::drain::DrainRequest {
                        request_id,
                        timeout_seconds,
                    },
                )
                .await?;
            loop {
                let superseded = value
                    .policy
                    .as_ref()
                    .is_none_or(|p| p.request_id != request_id);
                if superseded {
                    eprintln!("request {request_id} was superseded by a later scheduling change");
                }
                if superseded || detach || value.phase != cell::drain::Phase::Draining {
                    if json {
                        crate::print_json(&value)?;
                    } else {
                        writeln!(crate::output::stdout(), "{node}: {}", value.phase)?;
                        for blocker in &value.blockers {
                            use cell::drain::Blocker;
                            let reason = match blocker {
                                Blocker::DirectInstance { instance } => {
                                    format!("instance {instance} requires operator action")
                                }
                                Blocker::RemovingInstance { instance } => format!(
                                    "instance {instance} is waiting for worker removal proof"
                                ),
                                Blocker::Job { instance, active } => {
                                    if *active {
                                        format!("job instance {instance} is still active")
                                    } else {
                                        format!(
                                            "completed or uncertain job instance {instance} requires operator action"
                                        )
                                    }
                                }
                                Blocker::Volume { volume } => {
                                    format!("volume {volume} remains on this node")
                                }
                                Blocker::PendingRun { request } => {
                                    format!("run request {request} remains assigned to this node")
                                }
                                Blocker::Service {
                                    workload,
                                    instance,
                                    reason,
                                    ..
                                } => format!("service {workload}, instance {instance}: {reason}"),
                            };
                            writeln!(crate::output::stdout(), "{reason}")?;
                        }
                    }
                    if superseded || !detach && value.phase != cell::drain::Phase::Drained {
                        return Ok(ExitCode::FAILURE);
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
                value = client.get(&path).await?;
            }
        }
        Commands::Recover {
            node,
            request,
            output,
        } => {
            let request = cell::cluster::RecoveryRequest::read(&request)?;
            if request.node != node {
                return Err(io::Error::other(
                    "recovery request does not match the selected node",
                ));
            }
            let file = JsonFile::create(&output)?;
            let certificate: cell::cluster::RecoveryCertificate =
                client.post("/v1/cluster/recover", &request).await?;
            file.publish(&certificate)?;
            writeln!(
                crate::output::stdout(),
                "recovery certificate written: {}",
                output.display()
            )?;
        }
    }
    Ok(ExitCode::SUCCESS)
}
