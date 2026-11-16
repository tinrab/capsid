use std::{
    ffi::OsString,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
};

use cell::{
    domain::{AttemptId, PreparationId, PullPolicy, RequestId},
    preparation,
};
use clap::{Parser, Subcommand};

use super::{
    checkpoint, cluster, context, egress, forward, job_group, key_value, ledger, peer, pool, proxy,
    registry, secret, template, workload, workspace,
};

const CONCEPTS: &str = "\
Commands are listed by concept:
  Sandboxes            run ps inspect attempts logs exec cp forward start stop cancel rm
                       checkpoint restore
  Jobs and services    deploy workload scale job-group
  Templates            template pool image pull
  Resources            volume network secret egress workspace ledger
  Hosts and clusters   up daemon context ssh node worker proxy cluster peer recovery
                       doctor version";

#[derive(Parser)]
#[command(
    name = "cell",
    version,
    about = "Run applications in microVMs",
    after_help = CONCEPTS
)]
pub(crate) struct Cli {
    #[arg(long, global = true, conflicts_with = "context")]
    pub(crate) socket: Option<PathBuf>,

    #[arg(long, global = true)]
    pub(crate) context: Option<String>,
    #[command(subcommand)]
    pub(crate) command: Commands,
}

#[derive(Subcommand)]
pub(crate) enum Commands {
    Run(Box<RunArgs>),

    Ps {
        #[arg(long)]
        json: bool,
    },

    Inspect {
        target: String,

        #[arg(long, conflicts_with = "request")]
        attempt: Option<AttemptId>,

        #[arg(long)]
        request: bool,
    },

    Attempts {
        target: String,
        #[arg(long)]
        json: bool,
    },

    Logs {
        target: String,

        #[arg(long)]
        attempt: Option<AttemptId>,
        #[arg(short = 'f', long)]
        follow: bool,
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[arg(long)]
        serial: bool,
    },

    Exec {
        target: String,

        #[arg(long)]
        attempt: Option<AttemptId>,

        #[arg(short = 'i', long)]
        interactive: bool,

        #[arg(short = 't', long)]
        tty: bool,

        #[arg(long, default_value_t = 0)]
        output_offset: u64,
        #[arg(short = 'w', long = "workdir")]
        working_directory: Option<String>,
        #[arg(short = 'u', long)]
        user: Option<String>,
        #[arg(short = 'e', long = "env")]
        environment: Vec<String>,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(last = true, required = true)]
        argv: Vec<String>,
    },

    Cp {
        source: OsString,
        destination: OsString,

        #[arg(long)]
        attempt: Option<AttemptId>,

        #[arg(long)]
        request_id: Option<RequestId>,

        #[arg(long)]
        json: bool,
    },

    Forward {
        target: String,
        ports: forward::Ports,
    },

    Start {
        target: String,
        #[arg(short = 'a', long, conflicts_with = "json")]
        attach: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Stop {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Cancel {
        request: RequestId,
    },

    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Checkpoint {
        #[command(subcommand)]
        command: checkpoint::Commands,
    },

    Restore {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Deploy {
        file: PathBuf,

        #[arg(long)]
        egress_policy: Option<String>,

        #[arg(short = 'd', long)]
        detach: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Workload {
        #[command(subcommand)]
        command: workload::Commands,
    },

    Scale {
        target: String,
        #[arg(long)]
        replicas: u16,
        #[arg(short = 'd', long)]
        detach: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    JobGroup {
        #[command(subcommand)]
        command: job_group::Commands,
    },

    Template {
        #[command(subcommand)]
        command: template::Commands,
    },

    Pool {
        #[command(subcommand)]
        command: pool::Commands,
    },

    Image {
        #[command(subcommand)]
        command: ImageCommands,
    },

    Pull {
        image: cell_registry::RegistryReference,

        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Volume {
        #[command(subcommand)]
        command: VolumeCommands,
    },

    Network {
        #[command(subcommand)]
        command: NetworkCommands,
    },

    Ledger {
        #[command(subcommand)]
        command: ledger::Commands,
    },

    Secret {
        #[command(subcommand)]
        command: secret::Commands,
    },

    Registry {
        #[command(subcommand)]
        command: registry::Commands,
    },

    Egress {
        #[command(subcommand)]
        command: egress::Commands,
    },

    Workspace {
        #[command(subcommand)]
        command: workspace::Commands,
    },

    Up {
        #[arg(long, conflicts_with = "system")]
        user: bool,

        #[arg(long, conflicts_with = "user")]
        system: bool,

        #[arg(long)]
        unit: Option<String>,
    },

    Daemon {
        #[arg(long, default_value = "/var/lib/cell")]
        state_dir: PathBuf,

        #[arg(long)]
        secret_key_file: Option<PathBuf>,
        #[arg(long)]
        diagnostic_unjailed: bool,

        #[arg(long)]
        guest_assets: Option<PathBuf>,

        #[arg(long)]
        docker_socket: Option<PathBuf>,

        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,

        #[arg(long, requires = "docker_socket", default_value = "standard")]
        require_isolation: cell::domain::Isolation,

        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,

        #[arg(long)]
        cache_limit_mib: Option<u64>,

        #[arg(long, default_value = "2")]
        builder_concurrency: preparation::BuilderConcurrency,

        #[arg(long)]
        registry_http_loopback: Vec<String>,

        #[arg(long)]
        registry_ca: Vec<PathBuf>,

        #[arg(long, default_value = "1.1.1.1")]
        dns_upstream: Ipv4Addr,

        #[arg(long)]
        egress_deny: Vec<Ipv4Addr>,
    },

    Context {
        #[command(subcommand)]
        command: context::Commands,
    },

    Ssh {
        destination: Option<String>,
        #[arg(last = true)]
        argv: Vec<String>,
    },

    Node {
        #[command(subcommand)]
        command: NodeCommands,
    },

    Worker {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        diagnostic_unjailed: bool,

        #[arg(long = "label", value_parser = key_value)]
        labels: Vec<(String, String)>,

        #[arg(long, conflicts_with = "libp2p_ingress")]
        ingress_endpoint: Option<cell::cluster::Endpoint>,

        #[arg(long)]
        libp2p_ingress: bool,

        #[arg(long, conflicts_with_all = ["ingress_endpoint", "libp2p_ingress"])]
        control_only: bool,

        #[arg(long, default_value = "1.1.1.1")]
        dns_upstream: Ipv4Addr,

        #[arg(long)]
        egress_deny: Vec<Ipv4Addr>,

        #[arg(long, requires = "guest_assets")]
        docker_socket: Option<PathBuf>,

        #[arg(long)]
        guest_assets: Option<PathBuf>,

        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,

        #[arg(long, requires = "docker_socket", default_value = "standard")]
        require_isolation: cell::domain::Isolation,

        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,
    },

    Proxy {
        #[command(subcommand)]
        command: proxy::Commands,
    },

    Cluster {
        #[command(subcommand)]
        command: cluster::Commands,
    },

    Peer {
        #[command(subcommand)]
        command: peer::Commands,
    },

    Recovery {
        #[command(subcommand)]
        command: RecoveryCommands,
    },

    Doctor {
        #[arg(long, default_value = ".")]
        storage_path: PathBuf,

        #[arg(long)]
        docker_socket: Option<PathBuf>,

        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,

        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,
        #[arg(long)]
        json: bool,
    },

    Version {
        #[arg(long)]
        json: bool,
    },

    #[command(hide = true)]
    Transport {
        #[arg(long)]
        protocol: u32,
    },

    #[command(hide = true)]
    Internal {
        #[command(subcommand)]
        command: InternalCommands,
    },
}

#[derive(Subcommand)]
pub(crate) enum VolumeCommands {
    Create {
        name: String,

        #[arg(long)]
        node: Option<cell::domain::NodeId>,
        #[arg(long, value_parser = cell::volume::parse_size)]
        size: u64,
        #[arg(long, default_value_t = 0)]
        uid: u32,
        #[arg(long, default_value_t = 0)]
        gid: u32,

        #[arg(long, default_value = "ext4")]
        filesystem: cell::volume::Filesystem,

        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },

    Ls {
        #[arg(long)]
        json: bool,
    },

    Inspect {
        target: String,
    },

    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

#[derive(Subcommand)]
pub(crate) enum ImageCommands {
    Import {
        archive: PathBuf,
        #[arg(long)]
        name: String,
        #[arg(long)]
        reference: Option<String>,

        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Ls {
        #[arg(long)]
        json: bool,
    },

    Inspect {
        name: String,
    },

    Usage {
        #[arg(long)]
        json: bool,
    },

    Prune {
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum RecoveryCommands {
    Inspect {
        #[arg(long)]
        state_dir: PathBuf,
    },
}

#[derive(Subcommand)]
pub(crate) enum NodeCommands {
    Networking {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },

    ConfigurePeer {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        config: PathBuf,
    },

    ActivatePeer {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        peer_state_dir: PathBuf,
        #[arg(long)]
        expected: cell_p2p::PeerId,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },

    BindPeer {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },

    PeerProof {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        peer_state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },

    RecoveryRequest {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,

        #[arg(long)]
        replace_pending: bool,
    },

    Recover {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        certificate: PathBuf,
    },

    Status {
        #[arg(long)]
        state_dir: PathBuf,
    },

    Inspect,

    Join {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        enrollment_file: PathBuf,

        #[arg(long)]
        peer_config: Option<PathBuf>,
    },

    JoinController {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        enrollment_file: PathBuf,
        #[arg(long)]
        address: SocketAddr,
    },

    Probe {
        #[arg(long)]
        state_dir: PathBuf,
    },

    Renew {
        #[arg(long)]
        state_dir: PathBuf,
    },
}

impl Cli {
    pub(crate) fn validate_target(&self) -> io::Result<()> {
        let (context, socket) = match &self.command {
            Commands::Daemon { .. } | Commands::Transport { .. } | Commands::Up { .. } => {
                (false, true)
            }
            Commands::Ssh { .. } => (true, false),
            Commands::Secret {
                command: secret::Commands::Keygen { .. },
            }
            | Commands::Version { .. }
            | Commands::Peer { .. }
            | Commands::Recovery { .. }
            | Commands::Doctor { .. }
            | Commands::Proxy { .. }
            | Commands::Worker { .. }
            | Commands::Context { .. }
            | Commands::Internal { .. }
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
            } => (false, false),
            _ => (true, true),
        };
        if self.context.is_some() && !context || self.socket.is_some() && !socket {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "this command operates on the invoking host; remove unsupported --context or --socket flags",
            ));
        }
        Ok(())
    }
}

#[derive(Subcommand, Debug)]
pub enum NetworkCommands {
    Create {
        name: cell::private_network::Name,
        #[arg(long = "service", required = true)]
        services: Vec<cell::private_network::ServicePort>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },

    Ls,

    Inspect {
        target: String,
    },

    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

#[derive(clap::Args)]
pub(crate) struct RunArgs {
    #[arg(long, conflicts_with_all = ["prepared", "image", "worker"])]
    pub(crate) template: Option<String>,
    #[arg(long)]
    pub(crate) name: Option<String>,
    #[arg(long, required_unless_present_any = ["image", "template"], conflicts_with_all = ["image", "template"])]
    pub(crate) prepared: Option<PathBuf>,

    #[arg(long = "node", requires = "detach")]
    pub(crate) worker: Option<cell::domain::NodeId>,
    #[arg(required_unless_present_any = ["prepared", "template"], conflicts_with_all = ["prepared", "template"])]
    pub(crate) image: Option<String>,

    #[arg(long = "pull", default_value = "missing", conflicts_with = "prepared")]
    pub(crate) pull_policy: PullPolicy,
    #[arg(long)]
    pub(crate) entrypoint: Option<String>,
    #[arg(short = 'e', long = "env")]
    pub(crate) environment: Vec<String>,

    #[arg(long = "secret-env")]
    pub(crate) secret_environment: Vec<String>,

    #[arg(long = "ledger")]
    pub(crate) ledgers: Vec<cell::ledger::Binding>,
    #[arg(short = 'w', long = "workdir")]
    pub(crate) working_directory: Option<String>,
    #[arg(short = 'u', long)]
    pub(crate) user: Option<String>,
    #[arg(long)]
    pub(crate) stop_signal: Option<cell_protocol::StopSignal>,

    #[arg(long, conflicts_with = "readiness_file")]
    pub(crate) readiness_http: Option<String>,

    #[arg(long, conflicts_with = "readiness_http")]
    pub(crate) readiness_file: Option<String>,

    #[arg(short = 'p', long = "publish")]
    pub(crate) published_ports: Vec<cell::ports::PublishedPort>,

    #[arg(long = "mount")]
    pub(crate) mounts: Vec<cell::volume::MountRequest>,

    #[arg(long = "workspace")]
    pub(crate) workspaces: Vec<cell::workspace::MountRequest>,

    #[arg(long)]
    pub(crate) network: Option<String>,

    #[arg(long = "private-service", requires = "network")]
    pub(crate) private_services: Vec<cell::private_network::ServicePort>,

    #[arg(long = "allow-service", requires = "network")]
    pub(crate) allowed_services: Vec<cell::private_network::ServicePort>,

    #[arg(long, env = "CELL_EGRESS", default_value = "public")]
    pub(crate) egress: cell::egress::EgressPolicy,

    #[arg(long, conflicts_with = "egress")]
    pub(crate) egress_policy: Option<String>,
    #[arg(short = 'd', long)]
    pub(crate) detach: bool,

    #[arg(long = "rm")]
    pub(crate) auto_remove: bool,

    #[arg(long, default_value = "never")]
    pub(crate) restart: cell::restart::Policy,
    #[arg(long)]
    pub(crate) request_id: Option<RequestId>,
    #[arg(long, default_value_t = 512)]
    pub(crate) memory_mib: u32,
    #[arg(long, default_value_t = 2048)]
    pub(crate) writable_mib: u32,
    #[arg(long, default_value_t = 1)]
    pub(crate) cpus: u8,

    #[arg(long, default_value_t = 0)]
    pub(crate) gpus: u8,

    #[arg(long, default_value = "firecracker")]
    pub(crate) runtime: cell::domain::Runtime,

    #[arg(long, default_value = "standard")]
    pub(crate) isolation: cell::domain::Isolation,
    #[arg(last = true)]
    pub(crate) argv: Vec<String>,
}

#[derive(Subcommand)]
pub(crate) enum InternalCommands {
    PrepareImage {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        id: PreparationId,
    },
    PrepareImageWorker {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        id: PreparationId,
        #[arg(long)]
        owner_pid: u32,
        #[arg(long)]
        owner_start_ticks: u64,
    },
    FormatPrivateDisk {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        instance: cell::domain::InstanceId,
        #[arg(long)]
        attempt: AttemptId,
        #[arg(long)]
        staging: cell::domain::DiskStagingId,
        #[arg(long)]
        owner_pid: u32,
        #[arg(long)]
        owner_start_ticks: u64,
    },
    PrepareVolume {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        id: cell::domain::VolumeId,
    },
    PublishService {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        workload: cell::domain::WorkloadId,
    },
    Supervise {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        attempt: AttemptId,
    },
    KillVmm {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        attempt: AttemptId,
    },
    NetworkGateway {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        attempt: AttemptId,
    },
    NetworkProxy {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        attempt: AttemptId,
    },
    NetworkDns {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        attempt: AttemptId,
    },
}
