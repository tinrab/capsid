//! Command-line syntax shared by the command handlers.

use super::{
    checkpoint, cluster, context, egress, forward, job_group, key_value, ledger, peer, pool, proxy,
    registry, secret, template, workload, workspace,
};
use cell::{
    domain::{AttemptId, PreparationId, PullPolicy, RequestId},
    preparation,
};
use clap::{Parser, Subcommand};
use std::{
    ffi::OsString,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
};

/// How the commands map onto Cell's model, shown under `cell --help`.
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
pub(super) struct Cli {
    /// Explicit daemon endpoint. Connection failure never changes this target.
    #[arg(long, global = true, conflicts_with = "context")]
    pub(super) socket: Option<PathBuf>,
    /// Saved daemon target. Overrides the active context without changing it.
    #[arg(long, global = true)]
    pub(super) context: Option<String>,
    #[command(subcommand)]
    pub(super) command: Commands,
}

#[derive(Subcommand)]
pub(super) enum Commands {
    /// Run a sandbox from an image, a template, or a prepared development fixture.
    Run(Box<RunArgs>),
    /// List retained sandboxes.
    Ps {
        #[arg(long)]
        json: bool,
    },
    /// Inspect configuration, operation, and execution identity.
    Inspect {
        target: String,
        /// Inspect one retained application attempt.
        #[arg(long, conflicts_with = "request")]
        attempt: Option<AttemptId>,
        /// Inspect a run request before creation or after its instance was removed.
        #[arg(long)]
        request: bool,
    },
    /// List a sandbox's prior outcomes and current attempt.
    Attempts {
        target: String,
        #[arg(long)]
        json: bool,
    },
    /// Read retained output; follow by byte offset without blocking guest execution.
    Logs {
        target: String,
        /// Read a specific application attempt instead of the current one.
        #[arg(long)]
        attempt: Option<AttemptId>,
        #[arg(short = 'f', long)]
        follow: bool,
        #[arg(long, default_value_t = 0)]
        offset: u64,
        #[arg(long)]
        serial: bool,
    },
    /// Execute a command, optionally streaming stdin or allocating a terminal.
    Exec {
        target: String,
        /// Pin a VM boot when retrying a command after a lost response.
        #[arg(long)]
        attempt: Option<AttemptId>,
        /// Stream standard input and output instead of retaining a small result.
        #[arg(short = 'i', long)]
        interactive: bool,
        /// Allocate a guest terminal. Local stdin and stdout must be terminals.
        #[arg(short = 't', long)]
        tty: bool,
        /// Resume output at this byte position when retrying a streaming command.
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
    /// Copy files between the invoking machine and one guest.
    Cp {
        source: OsString,
        destination: OsString,
        /// Preserve a selected application boot while retrying a running copy.
        #[arg(long)]
        attempt: Option<AttemptId>,
        /// Reuse the original upload identity after an uncertain response.
        #[arg(long)]
        request_id: Option<RequestId>,
        /// Emit the verified transfer receipt as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Forward laptop loopback TCP to a declared port in one sandbox.
    Forward {
        target: String,
        ports: forward::Ports,
    },
    /// Launch another attempt using a sandbox's retained configuration and disk.
    Start {
        target: String,
        #[arg(short = 'a', long, conflicts_with = "json")]
        attach: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Stop execution while retaining files.
    Stop {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Prevent a waiting run request from creating a sandbox.
    Cancel { request: RequestId },
    /// Remove a stopped sandbox's owned resources.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// Save, inspect, and delete full local session checkpoints.
    Checkpoint {
        #[command(subcommand)]
        command: checkpoint::Commands,
    },
    /// Resume a checkpoint's original sandbox under a new authorized attempt.
    Restore {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Deploy a service or finite job from a local TOML definition.
    Deploy {
        file: PathBuf,
        /// Pin a restricted policy name or UUID:REVISION instead of file egress;
        /// prefix `brokered:` to keep public access and add its broker routes.
        #[arg(long)]
        egress_policy: Option<String>,
        /// Return after accepting the declaration, before acquisition and launch finish.
        #[arg(short = 'd', long)]
        detach: bool,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Inspect and remove declarative workloads.
    Workload {
        #[command(subcommand)]
        command: workload::Commands,
    },
    /// Set service replicas manually and pause any autoscaling policy.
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
    /// Queue ordinary finite jobs under a durable concurrency budget.
    JobGroup {
        #[command(subcommand)]
        command: job_group::Commands,
    },
    /// Create, inspect, and delete reusable filesystem templates.
    Template {
        #[command(subcommand)]
        command: template::Commands,
    },
    /// Manage local warm sandbox pools and disposable exclusive leases.
    Pool {
        #[command(subcommand)]
        command: pool::Commands,
    },
    /// Import and inspect application images.
    Image {
        #[command(subcommand)]
        command: ImageCommands,
    },
    /// Fetch a public registry image and prepare it on the selected node.
    Pull {
        image: cell_registry::RegistryReference,
        /// The runtime to prepare the image for.
        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// Manage named local disks independently of sandboxes.
    Volume {
        #[command(subcommand)]
        command: VolumeCommands,
    },
    /// Create and inspect private application networks.
    Network {
        #[command(subcommand)]
        command: NetworkCommands,
    },
    /// Manage ordered application ledgers that outlive any one sandbox.
    Ledger {
        #[command(subcommand)]
        command: ledger::Commands,
    },
    /// Manage encrypted application values without returning plaintext.
    Secret {
        #[command(subcommand)]
        command: secret::Commands,
    },
    /// Log in to image registries with credentials kept in managed secrets.
    Registry {
        #[command(subcommand)]
        command: registry::Commands,
    },
    /// Manage restricted destination policies and fixed-upstream broker routes.
    Egress {
        #[command(subcommand)]
        command: egress::Commands,
    },
    /// Manage retained shared workspaces and execution-scoped attachments.
    Workspace {
        #[command(subcommand)]
        command: workspace::Commands,
    },
    /// Start the installed local service using its saved socket and service settings.
    Up {
        /// Use the invoking user's service manager.
        #[arg(long, conflicts_with = "system")]
        user: bool,
        /// Explicitly use the system service manager.
        #[arg(long, conflicts_with = "user")]
        system: bool,
        /// Service name selected during installation.
        #[arg(long)]
        unit: Option<String>,
    },
    /// Serve the local API and reconcile workloads.
    Daemon {
        #[arg(long, default_value = "/var/lib/cell")]
        state_dir: PathBuf,
        /// Protected external key for managed secrets; never generated implicitly.
        #[arg(long)]
        secret_key_file: Option<PathBuf>,
        #[arg(long)]
        diagnostic_unjailed: bool,
        /// Trusted builder and application-runtime bundle selected by the host.
        #[arg(long)]
        guest_assets: Option<PathBuf>,
        /// Run `docker` instances through this Docker Engine API socket.
        #[arg(long)]
        docker_socket: Option<PathBuf>,
        /// Run gVisor instances with this Docker runtime, once it passes a probe.
        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,
        /// Refuse Docker instances with weaker isolation, such as plain runc.
        #[arg(long, requires = "docker_socket", default_value = "standard")]
        require_isolation: cell::domain::Isolation,
        /// Run gVisor instances with GPUs with this Docker runtime (nvproxy).
        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,
        /// Limit stored cache data and reserved publication bytes. Persisted on the node.
        #[arg(long)]
        cache_limit_mib: Option<u64>,
        /// Maximum active image builders, including uncertain preparations (1..=4).
        #[arg(long, default_value = "2")]
        builder_concurrency: preparation::BuilderConcurrency,
        /// Permit HTTP to an exact literal loopback registry authority for development.
        #[arg(long)]
        registry_http_loopback: Vec<String>,
        /// Additional host-selected PEM root certificate for verified registry TLS.
        #[arg(long)]
        registry_ca: Vec<PathBuf>,
        /// Public IPv4 recursive DNS server used by guest egress.
        #[arg(long, default_value = "1.1.1.1")]
        dns_upstream: Ipv4Addr,
        /// Additional public management addresses that guests must not reach.
        #[arg(long)]
        egress_deny: Vec<Ipv4Addr>,
    },
    /// Save and select local or SSH daemon targets.
    Context {
        #[command(subcommand)]
        command: context::Commands,
    },
    /// Open a host SSH session, distinct from exec inside an application VM.
    Ssh {
        destination: Option<String>,
        #[arg(last = true)]
        argv: Vec<String>,
    },
    /// Inspect the worker behind the selected local or SSH endpoint.
    Node {
        #[command(subcommand)]
        command: NodeCommands,
    },
    /// Run the enrolled worker agent on this machine.
    Worker {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        diagnostic_unjailed: bool,
        /// Advertise an operator label for cluster workload placement.
        #[arg(long = "label", value_parser = key_value)]
        labels: Vec<(String, String)>,
        /// Accept direct service traffic on an explicit private address.
        #[arg(long, conflicts_with = "libp2p_ingress")]
        ingress_endpoint: Option<cell::cluster::Endpoint>,
        /// Receive worker data through the enrolled host libp2p runtime.
        #[arg(long)]
        libp2p_ingress: bool,
        /// Disable data ingress instead of restoring the saved worker connectivity.
        #[arg(long, conflicts_with_all = ["ingress_endpoint", "libp2p_ingress"])]
        control_only: bool,
        /// Public IPv4 recursive DNS server used by guest egress.
        #[arg(long, default_value = "1.1.1.1")]
        dns_upstream: Ipv4Addr,
        /// Additional public management addresses that guests must not reach.
        #[arg(long)]
        egress_deny: Vec<Ipv4Addr>,
        /// Run `docker` instances through this Docker Engine API socket.
        #[arg(long, requires = "guest_assets")]
        docker_socket: Option<PathBuf>,
        /// Guest asset bundle whose static agent runs as each container's PID 1.
        #[arg(long)]
        guest_assets: Option<PathBuf>,
        /// Run gVisor instances with this Docker runtime, once it passes a probe.
        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,
        /// Refuse Docker instances with weaker isolation, such as plain runc.
        #[arg(long, requires = "docker_socket", default_value = "standard")]
        require_isolation: cell::domain::Isolation,
        /// Run gVisor instances with GPUs with this Docker runtime (nvproxy).
        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,
    },
    /// Enroll and run a traffic proxy on the invoking machine.
    Proxy {
        #[command(subcommand)]
        command: proxy::Commands,
    },
    /// Bootstrap a controller and issue or revoke worker enrollment credentials.
    Cluster {
        #[command(subcommand)]
        command: cluster::Commands,
    },
    /// Run optional standalone libp2p application networking without a controller or KVM.
    Peer {
        #[command(subcommand)]
        command: peer::Commands,
    },
    /// Inspect local offline recovery ownership without starting a daemon.
    Recovery {
        #[command(subcommand)]
        command: RecoveryCommands,
    },
    /// Check this host and current execution identity without changing configuration.
    Doctor {
        #[arg(long, default_value = ".")]
        storage_path: PathBuf,
        /// Also check the Docker Engine API behind this socket.
        #[arg(long)]
        docker_socket: Option<PathBuf>,
        /// Also check this Docker runtime's arguments for gVisor instances.
        #[arg(long, requires = "docker_socket")]
        gvisor_runtime: Option<String>,
        /// Also check this Docker runtime's arguments for gVisor GPU instances.
        #[arg(long, requires = "docker_socket")]
        gvisor_gpu_runtime: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show this executable's version and supported node state formats.
    Version {
        #[arg(long)]
        json: bool,
    },
    /// Bridge stdin/stdout to the explicitly selected local daemon socket for SSH.
    #[command(hide = true)]
    Transport {
        #[arg(long)]
        protocol: u32,
    },
    /// Helper processes spawned by Cell roles. Not a user interface.
    #[command(hide = true)]
    Internal {
        #[command(subcommand)]
        command: InternalCommands,
    },
}

#[derive(Subcommand)]
pub(super) enum VolumeCommands {
    /// Allocate and format an initially empty disk.
    Create {
        name: String,
        /// Allocate the disk on this enrolled worker.
        #[arg(long)]
        node: Option<cell::domain::NodeId>,
        #[arg(long, value_parser = cell::volume::parse_size)]
        size: u64,
        #[arg(long, default_value_t = 0)]
        uid: u32,
        #[arg(long, default_value_t = 0)]
        gid: u32,
        /// Use ext4-quota for the workspace storage service's backing disk.
        #[arg(long, default_value = "ext4")]
        filesystem: cell::volume::Filesystem,
        /// The runtime whose instances mount the volume.
        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
        #[arg(long)]
        json: bool,
    },
    /// List retained named disks.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect allocation, lifecycle, and retained references.
    Inspect { target: String },
    /// Delete an unreferenced disk after confirming exclusive ownership.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

#[derive(Subcommand)]
pub(super) enum ImageCommands {
    /// Convert a local OCI layout directory or archive on the selected host.
    Import {
        archive: PathBuf,
        #[arg(long)]
        name: String,
        #[arg(long)]
        reference: Option<String>,
        /// The runtime to prepare the image for.
        #[arg(long, default_value = "firecracker")]
        runtime: cell::domain::Runtime,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// List local image names and their preparation state.
    Ls {
        #[arg(long)]
        json: bool,
    },
    /// Inspect an image name or preparation ID, including retained evicted history.
    Inspect { name: String },
    /// Report cache usage and publication reservations.
    Usage {
        #[arg(long)]
        json: bool,
    },
    /// Remove unused cache content. Named images remain unless --all is set.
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
pub(super) enum RecoveryCommands {
    /// Read process, disk, builder, and worker/controller inventory as JSON.
    Inspect {
        /// Existing local node state directory.
        #[arg(long)]
        state_dir: PathBuf,
    },
}

#[derive(Subcommand)]
pub(super) enum NodeCommands {
    /// Inspect enrolled transport selection, peer binding, and live networking as JSON.
    Networking {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },
    /// Validate and install a peer profile on a stopped controller, worker, or proxy.
    ConfigurePeer {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        config: PathBuf,
    },
    /// Install a replacement transport key on a stopped enrolled node. Grants no Cell authority.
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
    /// Bind this enrolled node to its persistent peer identity through authenticated management.
    BindPeer {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },
    /// Export a public possession proof for explicit administrator peer-key replacement.
    PeerProof {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        peer_state_dir: PathBuf,
        #[arg(long, default_value = "worker")]
        role: cell::cluster::Role,
    },
    /// Retain a new local key and export its public request for operator recovery.
    RecoveryRequest {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        output: PathBuf,
        /// Abandon a pending key when its certificate has expired or been superseded.
        #[arg(long)]
        replace_pending: bool,
    },
    /// Verify and install an operator-issued certificate without changing worker identity.
    Recover {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        certificate: PathBuf,
    },
    /// Inspect the local agent's saved state and actual process identity.
    Status {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Show persistent identity, runtime, and observed host capacity as JSON.
    Inspect,
    /// Enroll empty local worker state using a private controller-issued file.
    Join {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        enrollment_file: PathBuf,
        /// Select the host peer profile before enrollment.
        #[arg(long)]
        peer_config: Option<PathBuf>,
    },
    /// Join empty local state to a cluster as another controller, before
    /// starting its daemon. The daemon then receives controller state from the
    /// leader and listens for other controllers at `--address`.
    JoinController {
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        enrollment_file: PathBuf,
        #[arg(long)]
        address: SocketAddr,
    },
    /// Verify enrolled local worker credentials against their controller over mTLS.
    Probe {
        #[arg(long)]
        state_dir: PathBuf,
    },
    /// Rotate a local worker's key and certificate before its certificate expires.
    Renew {
        #[arg(long)]
        state_dir: PathBuf,
    },
}

impl Cli {
    pub(super) fn validate_target(&self) -> io::Result<()> {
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

/// Private network catalogue operations.
#[derive(Subcommand, Debug)]
pub enum NetworkCommands {
    /// Create a network with fixed named TCP services.
    Create {
        name: cell::private_network::Name,
        #[arg(long = "service", required = true)]
        services: Vec<cell::private_network::ServicePort>,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
    /// List active networks and their private services.
    Ls,
    /// Inspect an immutable network and its service addresses.
    Inspect { target: String },
    /// Remove an unused network; retained instances keep it in use.
    Rm {
        target: String,
        #[arg(long)]
        request_id: Option<RequestId>,
    },
}

/// Inputs for one application launch, allocated only for the run command.
#[derive(clap::Args)]
pub(super) struct RunArgs {
    /// Cold-boot from a sealed local filesystem template. Private capacity must match its source.
    #[arg(long, conflicts_with_all = ["prepared", "image", "worker"])]
    pub(super) template: Option<String>,
    #[arg(long)]
    pub(super) name: Option<String>,
    #[arg(long, required_unless_present_any = ["image", "template"], conflicts_with_all = ["image", "template"])]
    pub(super) prepared: Option<PathBuf>,
    /// Execute on an enrolled worker. Initially requires detached mode.
    #[arg(long = "node", requires = "detach")]
    pub(super) worker: Option<cell::domain::NodeId>,
    #[arg(required_unless_present_any = ["prepared", "template"], conflicts_with_all = ["prepared", "template"])]
    pub(super) image: Option<String>,
    /// Acquire missing registry content, or require the local cache with never.
    #[arg(long = "pull", default_value = "missing", conflicts_with = "prepared")]
    pub(super) pull_policy: PullPolicy,
    #[arg(long)]
    pub(super) entrypoint: Option<String>,
    #[arg(short = 'e', long = "env")]
    pub(super) environment: Vec<String>,
    /// Inject an immutable managed value as ENV=UUID:REVISION after guest boot.
    #[arg(long = "secret-env")]
    pub(super) secret_environment: Vec<String>,
    /// Bind a ledger as NAME, NAME:read, or NAME:append; the guest reaches it at
    /// /run/cell/cell.sock.
    #[arg(long = "ledger")]
    pub(super) ledgers: Vec<cell::ledger::Binding>,
    #[arg(short = 'w', long = "workdir")]
    pub(super) working_directory: Option<String>,
    #[arg(short = 'u', long)]
    pub(super) user: Option<String>,
    #[arg(long)]
    pub(super) stop_signal: Option<cell_protocol::StopSignal>,
    /// Gate published traffic on an HTTP GET to guest loopback PORT:/path.
    #[arg(long, conflicts_with = "readiness_file")]
    pub(super) readiness_http: Option<String>,
    /// Gate published traffic on a regular file inside the guest.
    #[arg(long, conflicts_with = "readiness_http")]
    pub(super) readiness_file: Option<String>,
    /// Publish TCP as [IPv4:]HOST_PORT:GUEST_PORT, defaulting to loopback.
    #[arg(short = 'p', long = "publish")]
    pub(super) published_ports: Vec<cell::ports::PublishedPort>,
    /// Attach a named disk: volume=NAME,target=/directory,mode=rw or ro.
    #[arg(long = "mount")]
    pub(super) mounts: Vec<cell::volume::MountRequest>,
    /// Require shared files before launch: workspace=NAME,target=/workspaces/path,mode=ro or rw.
    #[arg(long = "workspace")]
    pub(super) workspaces: Vec<cell::workspace::MountRequest>,
    /// Attach to a private network by name or immutable identity.
    #[arg(long)]
    pub(super) network: Option<String>,
    /// Provide a private NAME:PORT without publishing a host port.
    #[arg(long = "private-service", requires = "network")]
    pub(super) private_services: Vec<cell::private_network::ServicePort>,
    /// Permit outgoing connections to private NAME:PORT.
    #[arg(long = "allow-service", requires = "network")]
    pub(super) allowed_services: Vec<cell::private_network::ServicePort>,
    /// Guest IPv4 internet access. Private attachment is independent.
    #[arg(long, env = "CELL_EGRESS", default_value = "public")]
    pub(super) egress: cell::egress::EgressPolicy,
    /// Select a restricted policy name or immutable UUID:REVISION before creation;
    /// prefix `brokered:` to keep public access and add its broker routes.
    #[arg(long, conflicts_with = "egress")]
    pub(super) egress_policy: Option<String>,
    #[arg(short = 'd', long)]
    pub(super) detach: bool,
    /// Remove instance-owned files after execution; keep named volumes.
    #[arg(long = "rm")]
    pub(super) auto_remove: bool,
    /// Retry confirmed failures, or recover unless explicitly stopped.
    #[arg(long, default_value = "never")]
    pub(super) restart: cell::restart::Policy,
    #[arg(long)]
    pub(super) request_id: Option<RequestId>,
    #[arg(long, default_value_t = 512)]
    pub(super) memory_mib: u32,
    #[arg(long, default_value_t = 2048)]
    pub(super) writable_mib: u32,
    #[arg(long, default_value_t = 1)]
    pub(super) cpus: u8,
    /// Whole GPUs, assigned to the instance until it is removed (docker only).
    #[arg(long, default_value_t = 0)]
    pub(super) gpus: u8,
    /// What executes the instance.
    #[arg(long, default_value = "firecracker")]
    pub(super) runtime: cell::domain::Runtime,
    /// What stands between the application and the host kernel.
    #[arg(long, default_value = "standard")]
    pub(super) isolation: cell::domain::Isolation,
    #[arg(last = true)]
    pub(super) argv: Vec<String>,
}

/// Helper process entry points, each launched with a durable owner record.
#[derive(Subcommand)]
pub(super) enum InternalCommands {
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
