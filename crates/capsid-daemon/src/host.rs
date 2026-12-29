use std::{
    net::Ipv4Addr,
    num::NonZeroU8,
    path::{Path, PathBuf},
};

use capsid_artifact::ArtifactCache;
pub use capsid_attempt::network::DEFAULT_DNS_UPSTREAM;
use capsid_attempt::network::NetworkOptions;
use capsid_cluster::agent;
use capsid_core::{ErrorReport, diagnostic, files};
use capsid_dataset as dataset;
use capsid_edge::Listen;
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, StorageOptions};
use capsid_identity::Connectivity;
use capsid_model::RuntimeMode;
pub use capsid_placement::node::{
    DEFAULT_CPU_OVERCOMMIT, MAX_CPU_OVERCOMMIT, MAX_MEMORY_OVERCOMMIT,
};
use capsid_preparation as preparation;
pub use capsid_runtime::gpu::{DEFAULT_HEADROOM_PERCENT, Version};
use capsid_runtime::{
    Drivers, GuestAssets,
    docker::Docker,
    gpu::{DriverList, Options},
    gvisor::Gvisor,
    host::Host as HostRuntime,
};
use capsid_worker::Host;
pub use capsid_worker::MemoryOptions;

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

    // The limit of the image cache in bytes.
    pub image_storage: Option<u64>,

    // The limit of the copies of datasets in bytes.
    pub dataset_storage: Option<u64>,

    pub storage: StorageOptions,

    // A list of driver versions to use instead of the one in this program.
    pub gpu_driver_list: Option<PathBuf>,

    pub gpu_headroom: u8,

    pub accept_gpu_driver: Option<Version>,
}

pub(crate) struct Runtime {
    pub(crate) host: Host,

    pub(crate) guest_assets: Option<PathBuf>,

    pub(crate) image_storage: Option<u64>,

    pub(crate) dataset_storage: Option<u64>,
}

impl RuntimeOptions {
    pub(crate) fn resolve(self, root: StateRoot) -> Result<Runtime> {
        let mode = capsid_host::runtime_mode()?;
        if mode == RuntimeMode::Confined {
            diagnostic::info!(
                "Firecracker VMs run confined, without the jailer; run the daemon as root to jail them"
            );
        }

        if self.allow_host_runtime {
            diagnostic::warning!("HOST RUNTIME: instances in the host runtime run unisolated");
        }

        let guest_assets = self.guest_assets;
        let mut loaded = guest_assets
            .as_deref()
            .map(preparation::guest_assets)
            .transpose()?;
        if let Some(assets) = &mut loaded {
            files::private_directory(&root)?;
            preparation::remember_bundles(&root, &mut assets.guest)?;
        }

        let docker = match self.docker_socket {
            Some(socket) => Some(Docker {
                socket,
                agent: assets_for("--docker-socket", loaded.as_ref())?
                    .agent
                    .clone(),
            }),
            None => None,
        };
        let gvisor = gvisor(self.runsc, loaded.as_ref(), mode, &root)?;
        let host_runtime = if self.allow_host_runtime {
            Some(HostRuntime {
                agent: assets_for("--allow-host-runtime", loaded.as_ref())?
                    .agent
                    .clone(),
            })
        } else {
            None
        };
        Ok(Runtime {
            host: Host {
                root,
                mode,
                drivers: Drivers::discover(
                    capsid_task::executable()?,
                    mode,
                    loaded.as_ref(),
                    gvisor,
                    docker,
                    host_runtime,
                )?,
                network: NetworkOptions {
                    dns_upstream: self.dns_upstream,
                    protected_addresses: self.egress_deny,
                },
                cpu_overcommit: self.cpu_overcommit,
                memory: self.memory,
                storage: self.storage,
                gpus: gpus(
                    self.gpu_driver_list.as_deref(),
                    self.accept_gpu_driver,
                    self.gpu_headroom,
                )?,
            },
            guest_assets,
            image_storage: self.image_storage,
            dataset_storage: self.dataset_storage,
        })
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
            assets.agent.clone(),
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
    let runtime = config.runtime.resolve(config.state_dir)?;
    ArtifactCache::create(&runtime.host.root, runtime.image_storage)?;
    dataset::limit(&runtime.host.root, runtime.dataset_storage)?;
    agent::serve(runtime.host, config.edge, connectivity).await?;
    Ok(())
}
