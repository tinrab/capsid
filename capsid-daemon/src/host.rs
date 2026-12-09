use std::{net::Ipv4Addr, path::PathBuf};

pub use capsid_attempt::network::DEFAULT_DNS_UPSTREAM;
use capsid_attempt::network::NetworkOptions;
use capsid_cluster as cluster;
use capsid_core::diagnostic;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_identity::Connectivity;
use capsid_model::{Isolation, RuntimeMode, cluster::Labels};
use capsid_preparation as preparation;
use capsid_runtime::{Drivers, Host as HostRuntime, docker::Docker};
use capsid_worker::Host;

// The instance runtimes a host offers, as its command line chose them.
pub struct RuntimeOptions {
    pub diagnostic_unjailed: bool,

    pub guest_assets: Option<PathBuf>,

    pub docker_socket: Option<PathBuf>,

    pub gvisor_runtime: Option<String>,

    pub require_isolation: Isolation,

    pub gvisor_gpu_runtime: Option<String>,

    pub allow_host_runtime: bool,

    pub dns_upstream: Ipv4Addr,

    pub egress_deny: Vec<Ipv4Addr>,
}

pub(crate) struct Runtime {
    pub(crate) host: Host,

    pub(crate) guest_assets: Option<PathBuf>,
}

impl RuntimeOptions {
    pub(crate) fn resolve(self, root: StateRoot) -> Result<Runtime> {
        if self.diagnostic_unjailed {
            diagnostic::warning!(
                "DIAGNOSTIC ONLY: trusted fixtures run without jailer or host cgroup containment"
            );
        }

        if self.allow_host_runtime {
            diagnostic::warning!("HOST RUNTIME: instances in the host runtime run unisolated");
        }

        let guest_assets = self.guest_assets;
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
        let host_runtime = self
            .allow_host_runtime
            .then(|| {
                let assets = guest_assets.as_deref().ok_or_else(|| {
                    Error::invalid("--allow-host-runtime needs a guest asset bundle")
                })?;
                Ok::<_, Error>(HostRuntime {
                    agent: preparation::guest_agent(assets)?,
                })
            })
            .transpose()?;
        Ok(Runtime {
            host: Host {
                root,
                mode: RuntimeMode::selected(self.diagnostic_unjailed),
                drivers: Drivers::discover(capsid_task::executable()?, docker, host_runtime)?,
                network: NetworkOptions {
                    dns_upstream: self.dns_upstream,
                    protected_addresses: self.egress_deny,
                },
            },
            guest_assets,
        })
    }
}

// What an enrolled worker starts from.
pub struct WorkerConfig {
    pub state_dir: StateRoot,

    pub runtime: RuntimeOptions,

    pub labels: Labels,

    pub taints: Labels,

    // How controllers reach the worker; `None` keeps the choice saved at
    // enrollment.
    pub connectivity: Option<Connectivity>,
}

pub async fn serve_worker(config: WorkerConfig) -> Result<()> {
    let connectivity = match config.connectivity {
        Some(connectivity) => connectivity,
        None => Connectivity::load(&config.state_dir)?,
    };
    let runtime = config.runtime.resolve(config.state_dir)?;
    cluster::agent::serve(runtime.host, config.labels, config.taints, connectivity).await?;
    Ok(())
}
