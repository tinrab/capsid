use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZeroU8,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Duration,
};

use capsid_client::DEFAULT_SOCKET;
use capsid_core::units::MIB;
use capsid_daemon::{
    BuilderConcurrency,
    daemon::{self, Beside, Exit},
    host::{
        self, DEFAULT_CPU_OVERCOMMIT, DEFAULT_DNS_UPSTREAM, DEFAULT_HEADROOM_PERCENT,
        DEFAULT_SHUTDOWN_TIMEOUT, ImageOptions, MAX_CPU_OVERCOMMIT, MAX_MEMORY_OVERCOMMIT,
        MemoryOptions, RuntimeOptions, Version, WorkerConfig,
    },
};
use capsid_edge::Listen;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, StorageOptions};
use capsid_identity::Connectivity;
use capsid_model::{cluster::Endpoint, project::parse_mib};
use clap::{Args, value_parser};

use crate::{cli::parse::duration, exit, mcp::remote};

// Hosts wait for their units to stop, so an operator who asked for a reboot does
// too.
const MAX_SHUTDOWN_TIMEOUT: Duration = Duration::from_mins(20);

#[derive(Args)]
pub(crate) struct RuntimeArgs {
    #[arg(
        long,
        env = "CAPSID_GUEST_ASSETS",
        help = "The guest asset bundle whose kernel and agent guests start with"
    )]
    guest_assets: Option<PathBuf>,

    #[arg(
        long,
        help = "The Docker socket to run containers through; the docker runtime is off without it"
    )]
    docker_socket: Option<PathBuf>,

    #[arg(
        long,
        value_name = "PATH",
        help = "The gVisor `runsc` to run sandboxes with; found on PATH by default"
    )]
    runsc: Option<PathBuf>,

    #[arg(
        long,
        help = "Offer the host runtime, which runs instances as this user's processes with no isolation; a project still needs a profile that lists it"
    )]
    allow_host_runtime: bool,

    #[arg(long, default_value_t = DEFAULT_DNS_UPSTREAM, help = "The DNS server that guests' names are resolved at")]
    dns_upstream: Ipv4Addr,

    #[arg(long, help = "An address that no guest reaches; repeat for several")]
    egress_deny: Vec<Ipv4Addr>,

    #[arg(
        long,
        default_value_t = DEFAULT_CPU_OVERCOMMIT,
        value_parser = cpu_overcommit,
        help = "How many vCPUs to promise for each CPU of this host; 1 gives every instance its full CPUs"
    )]
    cpu_overcommit: NonZeroU8,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = size,
        help = "How much of this host's memory instances may use, such as 24GiB; all of it by default"
    )]
    memory: Option<u64>,

    #[arg(
        long,
        default_value_t = NonZeroU8::MIN,
        value_parser = memory_overcommit,
        help = "How many times the sizes of instances may add up to the memory, from 1 to 16. Above 1, more instances fit that reserve less than their size, and some sleep when they all want their memory at once"
    )]
    memory_overcommit: NonZeroU8,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = size,
        help = "What checkpoints may take on this host, such as 200GiB; a quarter of the filesystem by default"
    )]
    checkpoint_storage: Option<u64>,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = size,
        help = "What images may take on this worker, such as 500GiB; half of the filesystem by default. A controller keeps the layers of every image"
    )]
    image_storage: Option<u64>,

    #[arg(
        long,
        default_value = "2",
        help = "How many disks of images this worker makes at once"
    )]
    builder_concurrency: BuilderConcurrency,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = size,
        help = "What copies of datasets may take on this worker, such as 1TiB; a quarter of the filesystem by default. A controller keeps every dataset"
    )]
    dataset_storage: Option<u64>,

    #[arg(
        long,
        value_name = "SIZE",
        value_parser = size,
        help = "What checkpoints must leave free on the filesystem; a tenth of it by default, at most 20GiB"
    )]
    disk_headroom: Option<u64>,

    #[arg(
        long,
        value_name = "FILE",
        help = "The NVIDIA driver versions that gVisor sandboxes may use, as JSON; replaces the list in this program"
    )]
    gpu_driver_list: Option<PathBuf>,

    #[arg(
        long,
        value_name = "VERSION",
        help = "Let gVisor sandboxes use this NVIDIA driver although it has known holes or runsc does not support it exactly; another version is checked again"
    )]
    accept_gpu_driver: Option<Version>,

    #[arg(
        long,
        value_name = "PERCENT",
        default_value_t = DEFAULT_HEADROOM_PERCENT,
        value_parser = value_parser!(u8).range(0..=100),
        help = "How much of this host's CPUs and memory instances without a GPU leave free while its GPUs are free"
    )]
    gpu_headroom: u8,

    #[arg(
        long,
        value_name = "DURATION",
        value_parser = shutdown_timeout,
        help = "How long sandboxes may take to fall asleep when this host goes down, before it stops them; 5m by default, and 0s stops them at once. A daemon that runs as a user gives them at most 45s"
    )]
    shutdown_timeout: Option<Duration>,

    #[arg(
        long,
        help = "Wake Firecracker VMs only under the kernel release that they fell asleep under; any other start is a fresh one. By default a newer kernel on the same host will do"
    )]
    strict_kernel: bool,
}

fn shutdown_timeout(value: &str) -> Result<Duration> {
    let timeout = duration(value)?;
    if timeout > MAX_SHUTDOWN_TIMEOUT {
        return Err(Error::invalid(format!(
            "a host waits at most {} minutes for its sandboxes to fall asleep",
            MAX_SHUTDOWN_TIMEOUT.as_secs() / 60
        )));
    }
    Ok(timeout)
}

fn size(value: &str) -> Result<u64> {
    parse_mib(value)?
        .checked_mul(MIB)
        .ok_or_else(|| Error::invalid("the size is too large"))
}

fn cpu_overcommit(value: &str) -> Result<NonZeroU8> {
    overcommit(value, MAX_CPU_OVERCOMMIT)
}

fn memory_overcommit(value: &str) -> Result<NonZeroU8> {
    overcommit(value, MAX_MEMORY_OVERCOMMIT)
}

fn overcommit(value: &str, most: u8) -> Result<NonZeroU8> {
    value
        .parse()
        .ok()
        .filter(|factor: &NonZeroU8| factor.get() <= most)
        .ok_or_else(|| Error::invalid(format!("overcommit is a whole number from 1 to {most}")))
}

impl From<RuntimeArgs> for RuntimeOptions {
    fn from(args: RuntimeArgs) -> Self {
        Self {
            guest_assets: args.guest_assets,
            docker_socket: args.docker_socket,
            runsc: args.runsc,
            allow_host_runtime: args.allow_host_runtime,
            dns_upstream: args.dns_upstream,
            egress_deny: args.egress_deny,
            cpu_overcommit: args.cpu_overcommit,
            memory: MemoryOptions {
                limit_bytes: args.memory,
                overcommit: args.memory_overcommit,
            },
            images: ImageOptions {
                limit_bytes: args.image_storage,
                builders: args.builder_concurrency,
            },
            dataset_storage: args.dataset_storage,
            gpu_driver_list: args.gpu_driver_list,
            accept_gpu_driver: args.accept_gpu_driver,
            gpu_headroom: args.gpu_headroom,
            shutdown_timeout: args.shutdown_timeout.unwrap_or(DEFAULT_SHUTDOWN_TIMEOUT),
            strict_kernel: args.strict_kernel,
            storage: StorageOptions {
                checkpoint_bytes: args.checkpoint_storage,
                headroom_bytes: args.disk_headroom,
            },
        }
    }
}

#[derive(Args)]
struct EdgeArgs {
    #[arg(
        long,
        help = "Serve the routes of every project at this address, such as 0.0.0.0:443; an enrolled worker also needs `capsid node allow-edge`"
    )]
    edge: Option<SocketAddr>,

    #[arg(
        long,
        requires = "edge",
        help = "A directory with NAME.crt and NAME.key files in PEM; without it, the edge speaks plain HTTP"
    )]
    edge_certificates: Option<PathBuf>,

    #[arg(
        long,
        requires = "edge",
        conflicts_with = "edge_behind_tls",
        help = "Serve certificates the leader gets from the cluster's ACME CA for the hosts of routes, and answer the CA's TLS-ALPN-01 challenges; `capsid certificate acme put` configures the CA"
    )]
    edge_acme: bool,

    #[arg(
        long,
        requires = "edge",
        conflicts_with = "edge_certificates",
        help = "A load balancer ends TLS on port 443 and passes requests to the edge; only it may reach the edge"
    )]
    edge_behind_tls: bool,

    #[arg(
        long,
        requires = "edge",
        help = "Take the addresses that the cluster's edges share, which changes this host's network; --edge is then 0.0.0.0 or [::] and a port"
    )]
    edge_shared: bool,
}

impl EdgeArgs {
    fn listen(self) -> Result<Option<Listen>> {
        if self.edge_shared
            && let Some(address) = self.edge
            && !address.ip().is_unspecified()
        {
            return Err(Error::invalid(format!(
                "an edge with shared addresses listens at all of the host's: --edge 0.0.0.0:{0} or [::]:{0}",
                address.port()
            )));
        }

        Ok(self.edge.map(|address| Listen {
            address,
            certificates: self.edge_certificates,
            acme: self.edge_acme,
            behind_tls: self.edge_behind_tls,
            shared: self.edge_shared,
        }))
    }
}

#[derive(Args)]
pub(crate) struct DaemonArgs {
    #[arg(
        long,
        default_value = "/var/lib/capsid",
        help = "Where the daemon keeps its state"
    )]
    state_dir: StateRoot,

    #[arg(long, help = "The file with the key that opens the keyring")]
    seal_file: Option<PathBuf>,

    #[arg(
        long,
        help = "A registry on this host to reach over plain HTTP, as HOST:PORT; repeat for several"
    )]
    registry_http_loopback: Vec<String>,

    #[arg(
        long,
        help = "A CA certificate in PEM to trust at registries; repeat for several"
    )]
    registry_ca: Vec<PathBuf>,

    #[arg(
        long,
        help = "Serve the API over TLS for tokens once this node is a cluster controller"
    )]
    api_listen: Option<SocketAddr>,

    #[arg(
        long,
        help = "Serve SSH to sandboxes for certificates of the projects' SSH authorities"
    )]
    ssh_listen: Option<SocketAddr>,

    #[arg(
        long,
        conflicts_with = "edge",
        help = "Run only a controller; instances go to the cluster's workers"
    )]
    no_worker: bool,

    #[command(flatten)]
    edge: EdgeArgs,

    #[command(flatten)]
    runtime: RuntimeArgs,
}

#[derive(Args)]
pub(crate) struct WorkerArgs {
    #[arg(long, help = "Where the daemon keeps its state")]
    state_dir: StateRoot,

    #[command(flatten)]
    edge: EdgeArgs,

    #[arg(
        long,
        conflicts_with = "libp2p_ingress",
        help = "The private address and port where other hosts reach this worker's instances"
    )]
    ingress_endpoint: Option<Endpoint>,

    #[arg(
        long,
        help = "Let other hosts reach this worker's instances through libp2p"
    )]
    libp2p_ingress: bool,

    #[arg(long, conflicts_with_all = ["ingress_endpoint", "libp2p_ingress"], help = "Let no other host reach this worker's instances")]
    control_only: bool,

    #[command(flatten)]
    runtime: RuntimeArgs,
}

pub(crate) async fn run(args: DaemonArgs, socket: Option<&Path>) -> Result<ExitCode> {
    capsid_host::raise_descriptor_limit()?;
    let exit = daemon::serve(daemon::Config {
        state_dir: args.state_dir,
        runtime: args.runtime.into(),
        socket: socket.map_or_else(|| DEFAULT_SOCKET.into(), Path::to_owned),
        seal_file: args.seal_file,
        registry_http_loopback: args.registry_http_loopback,
        registry_ca: args.registry_ca,
        api_listen: args.api_listen,
        ssh_listen: args.ssh_listen,
        beside: if args.no_worker {
            Beside::Nothing
        } else {
            Beside::Worker {
                edge: args.edge.listen()?,
            }
        },
        mcp: remote::tools(),
    })
    .await?;
    Ok(match exit {
        Exit::Stopped => ExitCode::SUCCESS,
        Exit::Poisoned => ExitCode::from(exit::TEMPORARY_FAILURE),
    })
}

pub(crate) async fn worker(args: WorkerArgs) -> Result<ExitCode> {
    capsid_host::raise_descriptor_limit()?;
    let connectivity = match args.ingress_endpoint {
        Some(endpoint) => Some(Connectivity::Direct(endpoint)),
        None if args.libp2p_ingress => Some(Connectivity::Libp2p),
        None if args.control_only => Some(Connectivity::ControlOnly),
        None => None,
    };
    host::serve_worker(WorkerConfig {
        state_dir: args.state_dir,
        runtime: args.runtime.into(),
        edge: args.edge.listen()?,
        connectivity,
    })
    .await?;
    Ok(ExitCode::SUCCESS)
}
