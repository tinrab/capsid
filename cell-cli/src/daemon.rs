use std::{
    collections::BTreeMap,
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    process::ExitCode,
};

use cell::{
    cluster::{self, connectivity::Connectivity},
    daemon::{self, Host},
    error::{Error, Result},
    internal,
    netns::{DEFAULT_DNS_UPSTREAM, NetworkOptions},
    preparation::{self, BuilderConcurrency},
    pull,
};
use cell_model::{
    Isolation, RuntimeMode,
    cluster::{Endpoint, Labels},
};
use cell_vmm::{Docker, Drivers};
use clap::Args;

use crate::{
    context,
    installation::{self, Installation},
};

const MIB: u64 = 1024 * 1024;

#[derive(Args)]
pub(crate) struct RuntimeArgs {
    #[arg(long)]
    diagnostic_unjailed: bool,

    #[arg(long, env = "CELL_GUEST_ASSETS")]
    guest_assets: Option<PathBuf>,

    #[arg(long)]
    docker_socket: Option<PathBuf>,

    #[arg(long, requires = "docker_socket")]
    gvisor_runtime: Option<String>,

    #[arg(long, requires = "docker_socket", default_value = "standard")]
    require_isolation: Isolation,

    #[arg(long, requires = "docker_socket")]
    gvisor_gpu_runtime: Option<String>,

    #[arg(long, default_value_t = DEFAULT_DNS_UPSTREAM)]
    dns_upstream: Ipv4Addr,

    #[arg(long)]
    egress_deny: Vec<Ipv4Addr>,
}

#[derive(Args)]
pub(crate) struct DaemonArgs {
    #[arg(long, default_value = "/var/lib/cell")]
    state_dir: PathBuf,

    #[arg(long)]
    secret_key_file: Option<PathBuf>,

    #[arg(long)]
    cache_limit_mib: Option<u64>,

    #[arg(long, default_value = "2")]
    builder_concurrency: BuilderConcurrency,

    #[arg(long)]
    registry_http_loopback: Vec<String>,

    #[arg(long)]
    registry_ca: Vec<PathBuf>,

    // Serves the API over TLS for tokens once this node is a cluster controller.
    #[arg(long)]
    api_listen: Option<SocketAddr>,

    #[command(flatten)]
    runtime: RuntimeArgs,
}

#[derive(Args)]
pub(crate) struct WorkerArgs {
    #[arg(long)]
    state_dir: PathBuf,

    #[arg(long = "label", value_parser = label)]
    labels: Vec<(String, String)>,

    #[arg(long, conflicts_with = "libp2p_ingress")]
    ingress_endpoint: Option<Endpoint>,

    #[arg(long)]
    libp2p_ingress: bool,

    #[arg(long, conflicts_with_all = ["ingress_endpoint", "libp2p_ingress"])]
    control_only: bool,

    #[command(flatten)]
    runtime: RuntimeArgs,
}

struct Runtime {
    host: Host,
    guest_assets: Option<PathBuf>,
}

impl RuntimeArgs {
    fn resolve(self, root: PathBuf) -> Result<Runtime> {
        if self.diagnostic_unjailed {
            eprintln!(
                "DIAGNOSTIC ONLY: trusted fixtures run without jailer or host cgroup containment"
            );
        }

        let installed = installation::current()?;
        let guest_assets = self
            .guest_assets
            .or_else(|| installed.as_ref().map(Installation::guest_assets));
        let docker = self
            .docker_socket
            .map(|socket| {
                let assets = guest_assets
                    .as_deref()
                    .ok_or_else(|| Error::invalid("--docker-socket needs a guest asset bundle"))?;
                Ok::<_, Error>(Docker {
                    socket,
                    agent: preparation::guest_agent(assets)?,
                    gvisor: self.gvisor_runtime,
                    minimum_isolation: self.require_isolation,
                    gvisor_gpu: self.gvisor_gpu_runtime,
                    gpus: Vec::new(),
                })
            })
            .transpose()?;
        let bundled = installed.map(|installed| installed.release.join("bin"));
        Ok(Runtime {
            host: Host {
                root,
                mode: RuntimeMode::selected(self.diagnostic_unjailed),
                drivers: Drivers::discover(internal::executable()?, bundled.as_deref(), docker)?,
                network: NetworkOptions {
                    dns_upstream: self.dns_upstream,
                    protected_addresses: self.egress_deny,
                },
            },
            guest_assets,
        })
    }
}

pub(crate) async fn run(args: DaemonArgs, socket: Option<&Path>) -> Result<ExitCode> {
    let runtime = args.runtime.resolve(args.state_dir)?;
    let cache_limit_bytes = args
        .cache_limit_mib
        .map(|mib| {
            mib.checked_mul(MIB)
                .filter(|bytes| *bytes > 0)
                .ok_or_else(|| Error::invalid("invalid cache limit"))
        })
        .transpose()?;
    daemon::serve(daemon::Config {
        host: runtime.host,
        socket: socket.map_or_else(|| context::DEFAULT_SOCKET.into(), Path::to_owned),
        secret_key_file: args.secret_key_file,
        guest_assets: runtime.guest_assets,
        cache_limit_bytes,
        builder_concurrency: args.builder_concurrency,
        registry: pull::registry_options(args.registry_http_loopback, &args.registry_ca)?,
        api_listen: args.api_listen,
    })
    .await?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) async fn worker(args: WorkerArgs) -> Result<ExitCode> {
    let mut labels = BTreeMap::new();
    for (key, value) in args.labels {
        if labels.insert(key.clone(), value).is_some() {
            return Err(Error::invalid(format!("duplicate worker label: {key}")));
        }
    }

    let labels = Labels::try_from(labels)?;

    let connectivity = match args.ingress_endpoint {
        Some(endpoint) => Connectivity::Direct(endpoint),
        None if args.libp2p_ingress => Connectivity::Libp2p,
        None if args.control_only => Connectivity::ControlOnly,
        None => Connectivity::load(&args.state_dir)?,
    };
    let runtime = args.runtime.resolve(args.state_dir)?;
    cluster::agent::serve(runtime.host, labels, connectivity).await?;
    Ok(ExitCode::SUCCESS)
}

pub(crate) fn label(assignment: &str) -> Result<(String, String)> {
    let (key, value) = assignment
        .split_once('=')
        .ok_or_else(|| Error::invalid("expected KEY=VALUE"))?;
    Labels::try_from(BTreeMap::from([(key.to_owned(), value.to_owned())]))?;
    Ok((key.to_owned(), value.to_owned()))
}
