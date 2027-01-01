use std::{
    net::Ipv4Addr,
    num::NonZeroU8,
    path::{Path, PathBuf},
    time::Duration,
};

pub use capsid_attempt::network::DEFAULT_DNS_UPSTREAM;
use capsid_attempt::network::NetworkOptions;
use capsid_cluster::agent;
use capsid_core::{ErrorReport, diagnostic};
use capsid_dataset as dataset;
use capsid_edge::Listen;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, StorageOptions};
use capsid_identity::Connectivity;
use capsid_model::RuntimeMode;
pub use capsid_placement::node::{
    DEFAULT_CPU_OVERCOMMIT, MAX_CPU_OVERCOMMIT, MAX_MEMORY_OVERCOMMIT,
};
use capsid_preparation::{self as preparation, sweep_image_work};
pub use capsid_runtime::gpu::{DEFAULT_HEADROOM_PERCENT, Version};
use capsid_runtime::{
    Drivers, GuestAssets,
    docker::Docker,
    gpu::{DriverList, Options},
    gvisor::Gvisor,
    host::Host as HostRuntime,
};
use capsid_worker::Host;
pub use capsid_worker::{DEFAULT_SHUTDOWN_TIMEOUT, ImageOptions, MemoryOptions};

// The instance runtimes a host offers, as its command line chose them.
pub struct RuntimeOptions {
    pub guest_assets: Option<PathBuf>,

    pub docker_socket: Option<PathBuf>,

    // Where `runsc` is; `None` looks for it on PATH.
    pub runsc: Option<PathBuf>,

    pub allow_host_runtime: bool,

    pub dns_upstream: Ipv4Addr,

    pub egress_deny: Vec<Ipv4Addr>,

    pub cpu_overcommit: NonZeroU8,

    pub memory: MemoryOptions,

    pub images: ImageOptions,

    // The limit of the copies of datasets in bytes.
    pub dataset_storage: Option<u64>,

    pub storage: StorageOptions,

    // A list of driver versions to use instead of the one in this program.
    pub gpu_driver_list: Option<PathBuf>,

    pub gpu_headroom: u8,

    pub accept_gpu_driver: Option<Version>,

    pub shutdown_timeout: Duration,

    pub strict_kernel: bool,
}

pub(crate) struct Runtime {
    pub(crate) host: Host,

    pub(crate) dataset_storage: Option<u64>,
}

impl RuntimeOptions {
    // The options of a controller whose host starts nothing.
    pub fn none() -> Self {
        Self {
            guest_assets: None,
            docker_socket: None,
            runsc: None,
            allow_host_runtime: false,
            dns_upstream: DEFAULT_DNS_UPSTREAM,
            egress_deny: Vec::new(),
            cpu_overcommit: DEFAULT_CPU_OVERCOMMIT,
            memory: MemoryOptions::default(),
            images: ImageOptions::default(),
            dataset_storage: None,
            storage: StorageOptions::default(),
            gpu_driver_list: None,
            gpu_headroom: DEFAULT_HEADROOM_PERCENT,
            accept_gpu_driver: None,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
            strict_kernel: false,
        }
    }

    // A controller without a worker gets no runtimes.
    pub(crate) fn resolve(self, root: StateRoot, worker: bool) -> Result<Runtime> {
        let mode = capsid_host::runtime_mode()?;
        if worker && mode == RuntimeMode::Confined {
            diagnostic::info!(
                "Firecracker VMs run confined, without the jailer; run the daemon as root to jail them"
            );
        }

        if self.allow_host_runtime {
            diagnostic::warning!("HOST RUNTIME: instances in the host runtime run unisolated");
        }

        let assets = self
            .guest_assets
            .as_deref()
            .map(preparation::guest_assets)
            .transpose()?;
        let drivers = if worker {
            self.drivers(mode, &root, assets)?
        } else {
            Drivers::without_runtimes(capsid_task::executable()?, mode, assets)
        };
        Ok(Runtime {
            host: Host {
                root,
                mode,
                drivers,
                network: NetworkOptions {
                    dns_upstream: self.dns_upstream,
                    protected_addresses: self.egress_deny,
                },
                cpu_overcommit: self.cpu_overcommit,
                memory: self.memory,
                storage: self.storage,
                images: self.images,
                gpus: gpus(
                    self.gpu_driver_list.as_deref(),
                    self.accept_gpu_driver,
                    self.gpu_headroom,
                )?,
                shutdown_timeout: self.shutdown_timeout,
            },
            dataset_storage: self.dataset_storage,
        })
    }

    fn drivers(
        &self,
        mode: RuntimeMode,
        root: &StateRoot,
        assets: Option<GuestAssets>,
    ) -> Result<Drivers> {
        let agent = |flag| Ok::<_, Error>(assets_for(flag, assets.as_ref())?.agent.path.clone());
        let docker = match &self.docker_socket {
            Some(socket) => Some(Docker {
                socket: socket.clone(),
                agent: agent("--docker-socket")?,
            }),
            None => None,
        };
        let gvisor = gvisor(self.runsc.clone(), assets.as_ref(), mode, root)?;
        let host = if self.allow_host_runtime {
            Some(HostRuntime {
                agent: agent("--allow-host-runtime")?,
            })
        } else {
            None
        };
        let mut drivers = Drivers::discover(
            capsid_task::executable()?,
            mode,
            assets,
            gvisor,
            docker,
            host,
        )?;
        if let Some(firecracker) = &mut drivers.firecracker {
            firecracker.strict_kernel = self.strict_kernel;
        }
        Ok(drivers)
    }
}

fn assets_for<'a>(flag: &str, assets: Option<&'a GuestAssets>) -> Result<&'a GuestAssets> {
    assets.ok_or_else(|| Error::invalid(format!("{flag} needs a guest asset bundle")))
}

fn gpus(list: Option<&Path>, accepted: Option<Version>, headroom_percent: u8) -> Result<Options> {
    if let Some(version) = &accepted {
        diagnostic::warning!(
            "GPU DRIVER: sandboxes may use driver {version} without a check for known holes"
        );
    }

    Ok(Options {
        drivers: list.map(DriverList::read).transpose()?.unwrap_or_default(),
        accepted,
        headroom_percent,
    })
}

// A host offers gVisor when it has a working `runsc`. One that the operator
// named must work; one that was only found on PATH may be left out.
fn gvisor(
    named: Option<PathBuf>,
    assets: Option<&GuestAssets>,
    mode: RuntimeMode,
    root: &StateRoot,
) -> Result<Option<Gvisor>> {
    let required = named.is_some();
    let Some(runsc) = named.or_else(Gvisor::locate) else {
        return Ok(None);
    };
    if assets.is_none() && !required {
        return Ok(None);
    }

    let assets = assets_for("--runsc", assets)?;
    match Gvisor::probe(&runsc, mode) {
        Ok(_) => Ok(Some(Gvisor::create(
            runsc,
            assets.agent.path.clone(),
            mode,
            &root.gvisor_trial(),
        )?)),
        Err(error) if required => Err(error.into()),
        Err(error) => {
            diagnostic::warning!("the gvisor runtime is unavailable: {}", error.report());
            Ok(None)
        }
    }
}

// What an enrolled worker starts from.
pub struct WorkerConfig {
    pub state_dir: StateRoot,

    pub runtime: RuntimeOptions,

    pub edge: Option<Listen>,

    // How controllers reach the worker; `None` keeps the choice saved at
    // enrollment.
    pub connectivity: Option<Connectivity>,
}

pub async fn serve_worker(config: WorkerConfig) -> Result<()> {
    let connectivity = match config.connectivity {
        Some(connectivity) => connectivity,
        None => Connectivity::load(&config.state_dir)?,
    };
    let runtime = config.runtime.resolve(config.state_dir, true)?;
    let root = &runtime.host.root;
    sweep_image_work(root, runtime.host.drivers.systemd.as_ref())?;
    dataset::limit(root, runtime.dataset_storage)?;
    agent::serve(runtime.host, config.edge, connectivity).await?;
    Ok(())
}
