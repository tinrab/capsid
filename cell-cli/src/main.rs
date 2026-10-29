//! Local CLI, daemon entry point, and independent VM supervisor entry point.

use std::{
    collections::BTreeMap,
    io::{self, Write},
    path::PathBuf,
    process::{Command, ExitCode},
    time::{Duration, Instant},
};

use cell::{
    api::{self, CreateRequest, ExecRequest, MutationRequest, RunRequest},
    client::Client,
    doctor::{self, CheckStatus, DoctorOptions},
    domain::{
        Attempt, AttemptId, Instance, InstanceSpec, ObservedState, Operation, OperationKind,
        OperationState, PreparationId, PullPolicy, RequestId, ResourceLimits, RunSpec, RunState,
        StartupStage,
    },
    preparation::{self, CatalogEntry, ImportRequest, Preparation, PreparationState},
    pruning::{PruneOperation, PruneRequest, PruneState},
    store::Creation,
    supervisor::{self, RuntimeMode},
    worker::DriverPaths,
};
use cell_protocol::{ExecState, ExitOutcome, GuestResult};
use clap::{Parser, Subcommand};

mod args;
use args::*;
mod images;
mod installation;
mod instances;
mod local_service;
mod private_network;
mod volumes;
mod workspace;
use images::wait_run;
use instances::*;
use volumes::volume_path;
mod autoscale;
mod checkpoint;
mod cluster;
mod context;
mod copy;
mod egress;
mod forward;
mod job_group;
mod output;
mod peer;
mod pool;
mod proxy;
mod secret;
mod template;
mod terminal;
mod tunnel;
mod workload;

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = if let Err(error) = cli.validate_target() {
        Err(error)
    } else {
        match &cli.command {
            Commands::Recovery {
                command: RecoveryCommands::Inspect { state_dir },
            } => (|| {
                let inventory = cell::recovery::inspect(state_dir)?;
                print_json(&inventory)?;
                Ok(if inventory.quiescent {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::FAILURE
                })
            })(),
            Commands::Version { json } => {
                if *json {
                    print_json(&serde_json::json!({
                        "schema_version": 1,
                        "version": env!("CARGO_PKG_VERSION"),
                        "fault_injection": cfg!(feature = "fault-injection"),
                        "managed_secret_service_version": 1,
                        "peer_network_version": cell_p2p::VERSION,
                        "state_versions": {
                            "controller": cell::store::CONTROLLER_SCHEMA_VERSION,
                            "worker": cell::store::WORKER_SCHEMA_VERSION,
                        },
                    }))
                    .map(|()| ExitCode::SUCCESS)
                } else {
                    println!("cell {}", env!("CARGO_PKG_VERSION"));
                    Ok(ExitCode::SUCCESS)
                }
            }
            Commands::PrepareImage { state_dir, id } => {
                preparation::run(state_dir, *id).map(|()| ExitCode::SUCCESS)
            }
            Commands::PrepareImageWorker {
                state_dir,
                id,
                owner_pid,
                owner_start_ticks,
            } => preparation::run_worker(
                state_dir,
                *id,
                cell::domain::ProcessIdentity {
                    pid: *owner_pid,
                    start_ticks: *owner_start_ticks,
                },
            )
            .map(|()| ExitCode::SUCCESS),
            Commands::FormatPrivateDisk {
                state_dir,
                instance,
                attempt,
                staging,
                owner_pid,
                owner_start_ticks,
            } => cell::formatter::run(
                state_dir,
                *instance,
                *attempt,
                *staging,
                cell::domain::ProcessIdentity {
                    pid: *owner_pid,
                    start_ticks: *owner_start_ticks,
                },
            )
            .map(|()| ExitCode::SUCCESS),
            Commands::PrepareVolume { state_dir, id } => {
                cell::volume_jobs::run_worker(state_dir, *id).map(|()| ExitCode::SUCCESS)
            }
            Commands::PublishService {
                state_dir,
                workload,
            } => cell::publication::run(state_dir, *workload).map(|()| ExitCode::SUCCESS),
            Commands::Supervise { state_dir, attempt } => {
                supervisor::run(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
            }
            Commands::NetworkGateway { state_dir, attempt } => {
                cell::egress::run_gateway(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
            }
            Commands::NetworkProxy { state_dir, attempt } => {
                cell::egress::run_proxy(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
            }
            Commands::NetworkDns { state_dir, attempt } => {
                cell::egress::run_dns(state_dir, *attempt).map(|()| ExitCode::SUCCESS)
            }
            Commands::KillVmm { state_dir, attempt } => {
                let result = (|| -> io::Result<()> {
                    let snapshot: supervisor::Snapshot = cell::host::read_json(
                        &state_dir
                            .join("attempts")
                            .join(attempt.to_string())
                            .join("status.json"),
                    )?;
                    if snapshot.attempt != *attempt
                        || snapshot.host_boot_id != cell::host::boot_id()?
                    {
                        return Err(io::Error::other(
                            "VMM identity does not belong to this boot attempt",
                        ));
                    }
                    if let supervisor::VmmState::Running { process } = snapshot.vmm {
                        cell::host::terminate_process(&process)
                    } else {
                        Err(io::Error::other("attempt has no running VMM"))
                    }
                })();
                result.map(|()| ExitCode::SUCCESS)
            }
            Commands::Doctor { storage_path, json } => doctor(storage_path.clone(), *json),
            _ => tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .and_then(|runtime| runtime.block_on(run(cli))),
        }
    };
    match result {
        Ok(code) => code,
        Err(e) if output::closed(&e) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("cell: {e}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> io::Result<ExitCode> {
    match cli.command {
        Commands::Peer { command } => {
            peer::run(command).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Tunnel { command } => {
            tunnel::run(command, cli.context.as_deref(), cli.socket.as_deref()).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Proxy { command } => {
            proxy::run(command).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Worker {
            state_dir,
            diagnostic_unjailed,
            labels,
            ingress_endpoint,
            relay,
            libp2p_ingress,
            control_only,
            dns_upstream,
            egress_deny,
        } => {
            let paths = DriverPaths {
                cell: std::env::current_exe()?,
                firecracker: executable("firecracker")?,
                jailer: executable("jailer")?,
            };
            let mut node_labels = BTreeMap::new();
            for (key, value) in labels {
                if node_labels.insert(key.clone(), value).is_some() {
                    return Err(io::Error::other(format!("duplicate worker label: {key}")));
                }
            }
            let connectivity = match (ingress_endpoint, relay) {
                (Some(endpoint), None) => cell::cluster::outbound::Connectivity::Direct(endpoint),
                (None, Some(relay)) => cell::cluster::outbound::Connectivity::Outbound(relay),
                (None, None) if libp2p_ingress => cell::cluster::outbound::Connectivity::Libp2p,
                (None, None) if control_only => cell::cluster::outbound::Connectivity::ControlOnly,
                (None, None) => cell::cluster::outbound::Connectivity::load(&state_dir)?,
                (Some(_), Some(_)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "worker data connectivity must select one mode",
                    ));
                }
            };
            cell::cluster::agent::serve_with_connectivity(
                state_dir,
                if diagnostic_unjailed {
                    RuntimeMode::DiagnosticUnjailed
                } else {
                    RuntimeMode::Jailed
                },
                paths,
                node_labels,
                connectivity,
                cell::egress::NetworkOptions {
                    dns_upstream,
                    protected_addresses: egress_deny,
                },
            )
            .await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::Status { state_dir },
        } => {
            print_json(&cell::cluster::agent::status(&state_dir)?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::Networking { state_dir, role },
        } => {
            print_json(&cell::cluster::peers::inspect(&state_dir, role).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::BindPeer { state_dir, role },
        } => {
            print_json(&cell::cluster::peers::bind(&state_dir, role).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::ConfigurePeer { state_dir, config },
        } => {
            let config = peer::profile(&config).await?;
            print_json(&cell::cluster::peers::configure_profile(
                &state_dir, &config,
            )?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command:
                NodeCommands::ActivatePeer {
                    state_dir,
                    peer_state_dir,
                    expected,
                    role,
                },
        } => {
            print_json(&cell::cluster::peers::activate(
                &state_dir,
                expected,
                &peer_state_dir,
                role,
            )?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command:
                NodeCommands::PeerProof {
                    state_dir,
                    peer_state_dir,
                    role,
                },
        } => {
            print_json(&cell::cluster::peers::replacement_proof(
                &state_dir,
                &peer_state_dir,
                role,
            )?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command:
                NodeCommands::Join {
                    state_dir,
                    enrollment_file,
                    peer_config,
                },
        } => {
            let config = match peer_config {
                Some(path) => Some(peer::profile(&path).await?),
                None => None,
            };
            print_json(&cell::cluster::join(&state_dir, &enrollment_file, config.as_ref()).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::Probe { state_dir },
        } => {
            print_json(&cell::cluster::probe(&state_dir).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command: NodeCommands::Renew { state_dir },
        } => {
            print_json(&cell::cluster::renew(&state_dir).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command:
                NodeCommands::RecoveryRequest {
                    state_dir,
                    output,
                    replace_pending,
                },
        } => {
            let file = output::JsonFile::create(&output)?;
            let request = cell::cluster::recovery_request(&state_dir, replace_pending)?;
            file.publish(&request)?;
            writeln!(
                output::stdout(),
                "recovery request written: {}",
                output.display()
            )?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Node {
            command:
                NodeCommands::Recover {
                    state_dir,
                    certificate,
                },
        } => {
            let certificate = cell::cluster::RecoveryCertificate::read(&certificate)?;
            print_json(&cell::cluster::recover(&state_dir, certificate).await?)?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Context { command } => {
            return context::execute(command).map(|()| ExitCode::SUCCESS);
        }
        Commands::Up { user, system, unit } => {
            return local_service::up(user, system, unit, cli.socket).await;
        }
        Commands::Transport { protocol } => {
            if protocol != cell::client::ssh::framing::VERSION {
                return Err(io::Error::other(
                    "unsupported SSH transport protocol; upgrade the client and remote helper together",
                ));
            }
            return remote_transport(
                cli.socket
                    .as_deref()
                    .unwrap_or(std::path::Path::new(context::DEFAULT_SOCKET)),
            )
            .await
            .map(|()| ExitCode::SUCCESS);
        }
        Commands::Secret {
            command: secret::Commands::Keygen { output },
        } => {
            return secret::keygen(output);
        }
        Commands::Ssh { destination, argv } => {
            return host_ssh(cli.context.as_deref(), destination.as_deref(), &argv);
        }
        _ => {}
    }
    let local_host = matches!(cli.command, Commands::Daemon { .. });
    let selected = if local_host {
        context::Selected {
            name: "local-host".into(),
            endpoint: context::Endpoint::Unix {
                socket: cli
                    .socket
                    .clone()
                    .unwrap_or_else(|| context::DEFAULT_SOCKET.into()),
            },
        }
    } else {
        context::select(cli.context.as_deref(), cli.socket.as_deref())?
    };
    let label = selected.label();
    let remote = matches!(selected.endpoint, context::Endpoint::Ssh { .. });
    if remote {
        eprintln!("Using {label}");
    }
    let client = selected.endpoint.client()?;
    run_selected(cli.command, client, cli.socket)
        .await
        .map_err(|error| {
            if remote {
                io::Error::new(error.kind(), format!("{label}: {error}"))
            } else {
                error
            }
        })
}

async fn remote_transport(socket: &std::path::Path) -> io::Result<()> {
    let mut stream = tokio::net::UnixStream::connect(socket)
        .await
        .map_err(|error| {
            io::Error::new(
                error.kind(),
                format!(
                    "remote daemon socket {}: {error}; the SSH login must have socket access",
                    socket.display()
                ),
            )
        })?;
    let mut framed =
        cell::client::ssh::framing::Framed::new(tokio::io::stdin(), tokio::io::stdout());
    tokio::io::copy_bidirectional(&mut stream, &mut framed).await?;
    Ok(())
}

fn host_ssh(
    context: Option<&str>,
    destination: Option<&str>,
    argv: &[String],
) -> io::Result<ExitCode> {
    if destination.is_some() && context.is_some() {
        return Err(io::Error::other(
            "choose either an SSH destination or --context, not both",
        ));
    }
    let endpoint = if let Some(destination) = destination {
        cell::client::ssh::Endpoint {
            destination: if destination.starts_with("ssh://") {
                destination.into()
            } else {
                format!("ssh://{destination}")
            },
            socket: context::DEFAULT_SOCKET.into(),
            remote_cell: "cell".into(),
            config: None,
        }
    } else {
        let selected = context::select(context, None)?;
        eprintln!("Host SSH using {}", selected.label());
        let context::Endpoint::Ssh { endpoint } = selected.endpoint else {
            return Err(io::Error::other(
                "host SSH requires an explicit destination or an SSH context",
            ));
        };
        endpoint
    };
    endpoint.validate()?;
    let mut command = Command::new("ssh");
    if let Some(config) = endpoint.config {
        command.arg("-F").arg(config);
    }
    let status = command
        .arg("--")
        .arg(endpoint.destination)
        .args(argv)
        .status()?;
    use std::os::unix::process::ExitStatusExt;
    Ok(exit_code(match status.code() {
        Some(code) => ExitOutcome::Code(code),
        None => ExitOutcome::Signal(status.signal().unwrap_or(1)),
    }))
}

async fn run_selected(
    command: Commands,
    client: Client,
    socket: Option<PathBuf>,
) -> io::Result<ExitCode> {
    match command {
        command @ (Commands::Image { .. } | Commands::Pull { .. }) => {
            return images::run(command, client).await;
        }
        command @ Commands::Network { .. } => return private_network::run(command, client).await,
        command @ Commands::Volume { .. } => return volumes::run(command, client).await,
        command @ (Commands::Attempts { .. }
        | Commands::Cancel { .. }
        | Commands::Cp { .. }
        | Commands::Exec { .. }
        | Commands::Inspect { .. }
        | Commands::Logs { .. }
        | Commands::Ps { .. }
        | Commands::Rm { .. }
        | Commands::Run(..)
        | Commands::Start { .. }
        | Commands::Stop { .. }) => return instances::run(command, client).await,
        command @ Commands::Daemon { .. } => {
            return local_service::run(command, socket).await;
        }
        Commands::Cluster { command } => return cluster::execute(&client, command).await,
        Commands::Node {
            command: NodeCommands::Inspect,
        } => {
            let node: cell::node::Inspection = client.get("/v1/node").await?;
            print_json(&node)?;
        }
        Commands::Forward { target, ports } => {
            return forward::run(client, &target, ports)
                .await
                .map(|()| ExitCode::SUCCESS);
        }
        Commands::Checkpoint { command } => {
            checkpoint::execute(&client, command).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Template { command } => {
            template::execute(&client, command).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Pool { command } => {
            pool::execute(&client, command).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Restore {
            target,
            request_id,
            json,
        } => {
            checkpoint::restore(&client, &target, request_id, json).await?;
            return Ok(ExitCode::SUCCESS);
        }
        Commands::Deploy {
            file,
            egress_policy,
            detach,
            request_id,
            json,
        } => {
            return workload::deploy(
                &client,
                &file,
                egress_policy.as_deref(),
                detach,
                request_id,
                json,
            )
            .await;
        }
        Commands::Workload { command } => return workload::execute(&client, command).await,
        Commands::JobGroup { command } => return job_group::execute(&client, command).await,
        Commands::Workspace { command } => return workspace::execute(&client, command).await,
        Commands::Secret { command } => return secret::execute(&client, command).await,
        Commands::Egress { command } => return egress::execute(&client, command).await,
        Commands::Scale {
            target,
            replicas,
            detach,
            request_id,
            json,
        } => {
            return workload::scale(&client, &target, replicas, detach, request_id, json).await;
        }
        Commands::Version { .. }
        | Commands::Peer { .. }
        | Commands::Tunnel { .. }
        | Commands::Up { .. }
        | Commands::Proxy { .. }
        | Commands::Worker { .. }
        | Commands::Node {
            command:
                NodeCommands::Join { .. }
                | NodeCommands::Networking { .. }
                | NodeCommands::BindPeer { .. }
                | NodeCommands::PeerProof { .. }
                | NodeCommands::ActivatePeer { .. }
                | NodeCommands::ConfigurePeer { .. }
                | NodeCommands::Probe { .. }
                | NodeCommands::Renew { .. }
                | NodeCommands::RecoveryRequest { .. }
                | NodeCommands::Recover { .. }
                | NodeCommands::Status { .. },
        }
        | Commands::Recovery { .. }
        | Commands::Doctor { .. }
        | Commands::Context { .. }
        | Commands::Transport { .. }
        | Commands::Ssh { .. }
        | Commands::PublishService { .. }
        | Commands::Supervise { .. }
        | Commands::KillVmm { .. }
        | Commands::PrepareImage { .. }
        | Commands::PrepareImageWorker { .. }
        | Commands::FormatPrivateDisk { .. }
        | Commands::PrepareVolume { .. }
        | Commands::NetworkDns { .. }
        | Commands::NetworkProxy { .. }
        | Commands::NetworkGateway { .. } => {
            return Err(io::Error::other("invalid asynchronous entry point"));
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn key_value(assignment: &str) -> Result<(String, String), String> {
    let (key, value) = assignment.split_once('=').ok_or("expected KEY=VALUE")?;
    let labels = BTreeMap::from([(key.to_owned(), value.to_owned())]);
    cell::node::validate_labels(&labels).map_err(|error| error.to_string())?;
    Ok((key.to_owned(), value.to_owned()))
}

fn parse_environment(assignments: Vec<String>) -> io::Result<BTreeMap<String, String>> {
    let mut values = BTreeMap::new();
    for assignment in assignments {
        let (key, value) = assignment.split_once('=').ok_or_else(|| {
            io::Error::other("--env expects NAME=VALUE; host environment is never inherited")
        })?;
        values.insert(key.to_owned(), value.to_owned());
    }
    Ok(values)
}

fn print_json(value: &impl serde::Serialize) -> io::Result<()> {
    output::json(&mut output::stdout().lock(), value, true)
}
fn executable(name: &str) -> io::Result<PathBuf> {
    if let Some(installed) = installation::current()? {
        let bundled = installed.release.join("bin").join(name);
        if bundled.is_file() {
            return Ok(bundled);
        }
    }
    let path = std::env::var_os("PATH").unwrap_or_default();
    for directory in std::env::split_paths(&path) {
        let path = directory.join(name);
        if path.is_file() {
            return std::fs::canonicalize(path);
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!("missing {name}; enter the host environment"),
    ))
}

fn doctor(storage_path: PathBuf, json: bool) -> io::Result<ExitCode> {
    let report = doctor::inspect(&DoctorOptions {
        storage_path,
        minimum_free_bytes: 3 * 1024 * 1024 * 1024,
    });
    let mut stdout = output::stdout().lock();
    if json {
        output::json(&mut stdout, &report, true)?;
    } else {
        for check in &report.checks {
            let label = match check.status {
                CheckStatus::Passed => "PASS",
                CheckStatus::Failed => "FAIL",
            };
            writeln!(stdout, "{label} {}: {}", check.name, check.detail)?;
            if let Some(remedy) = check.remedy {
                writeln!(stdout, "  {remedy}")?;
            }
        }
        writeln!(
            stdout,
            "Checks apply to this process. Full host qualification also requires the jailed boot test."
        )?;
    }
    Ok(if report.passed() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    })
}
