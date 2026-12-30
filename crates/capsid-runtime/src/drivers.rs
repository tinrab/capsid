use std::{collections::BTreeSet, path::PathBuf, sync::Arc};

use capsid_core::{ErrorReport, diagnostic};
use capsid_host::systemd::Units;
use capsid_model::{Runtime, RuntimeMode};
use capsid_protocol::ContentDigest;
use serde::{Deserialize, Serialize};

use crate::{
    Artifact, Error, Result, RuntimeConfig,
    docker::{Docker, Engine},
    firecracker::{Firecracker, VmFiles},
    gvisor::Gvisor,
    host::Host,
};

// The files of a host's guest asset bundle.
#[derive(Debug, Clone)]
pub struct GuestAssets {
    // Two hosts with the same one run the same guest code under every runtime.
    pub fingerprint: String,

    // What gVisor, Docker, and host instances mount.
    pub agent: Artifact,

    // What VMs boot.
    pub kernel: Artifact,

    pub runtime_disk: Artifact,

    // What the VMs boot that make disks of images.
    pub builder_disk: Artifact,

    // An OCI archive whose one layer holds `capsid-isolate`, the image that
    // script hosts run.
    pub script_host: Artifact,

    // An OCI archive of BuildKit, runc, and the `capsid-build` wrapper, the
    // image that `capsid build` runs.
    pub build: Artifact,

    // The kernels and runtime disks of the bundles that the host had before
    // under the same guest protocol, which checkpoints from before an upgrade
    // name.
    pub earlier: Vec<GuestBundle>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestBundle {
    pub kernel: ContentDigest,

    pub runtime_disk: ContentDigest,
}

impl GuestAssets {
    pub fn bundle(&self) -> GuestBundle {
        GuestBundle {
            kernel: self.kernel.digest.clone(),
            runtime_disk: self.runtime_disk.digest.clone(),
        }
    }

    // Whether a VM may run from `files` here. The runtime disk holds the agent
    // that the host talks to, so only the host's own bundles count.
    pub fn check_guest(&self, files: &VmFiles) -> Result<()> {
        let guest = GuestBundle {
            kernel: files.kernel.digest.clone(),
            runtime_disk: files.runtime_disk.digest.clone(),
        };
        if self.bundle() != guest && !self.earlier.contains(&guest) {
            return Err(Error::conflict(
                "the checkpoint's guest boots from assets that this worker never had",
            ));
        }
        Ok(())
    }

    // What a new VM runs from, with the disk of its image.
    pub fn vm_files(&self, application: Artifact) -> VmFiles {
        VmFiles {
            kernel: self.kernel.clone(),
            runtime_disk: self.runtime_disk.clone(),
            application,
        }
    }
}

// The runtimes this process can drive and the executable it starts helpers from.
#[derive(Clone)]
pub struct Drivers {
    pub executable: PathBuf,

    pub guest_assets: Option<Arc<GuestAssets>>,

    // The systemd manager that runs attempts as units with their limits;
    // Firecracker needs one.
    pub systemd: Option<Units>,

    pub firecracker: Option<Firecracker>,

    pub gvisor: Option<Gvisor>,

    pub docker: Option<DockerDriver>,

    // Offered only when the daemon is started with `--allow-host-runtime`.
    pub host: Option<Host>,
}

#[derive(Clone)]
pub struct DockerDriver {
    pub settings: Docker,

    pub engine: Engine,
}

impl Drivers {
    // What a controller that runs no instances needs.
    pub fn without_runtimes(
        executable: PathBuf,
        mode: RuntimeMode,
        assets: Option<GuestAssets>,
    ) -> Self {
        Self {
            executable,
            guest_assets: assets.map(Arc::new),
            systemd: Units::find(mode).ok(),
            firecracker: None,
            gvisor: None,
            docker: None,
            host: None,
        }
    }

    // A host with another runtime may lack Firecracker; any other host needs
    // it.
    pub fn discover(
        executable: PathBuf,
        mode: RuntimeMode,
        assets: Option<GuestAssets>,
        gvisor: Option<Gvisor>,
        docker: Option<Docker>,
        host: Option<Host>,
    ) -> Result<Self> {
        if host.is_some() {
            Host::probe()?;
        }

        let (systemd, located) = match Units::find(mode) {
            Ok(units) => (
                Some(units),
                if assets.is_some() {
                    Firecracker::locate(mode)
                } else {
                    Err(Error::invalid(
                        "sandboxes need a guest asset bundle; start the daemon with --guest-assets",
                    ))
                },
            ),
            Err(error) => (None, Err(error.into())),
        };
        let firecracker = match located {
            Ok(tools) => Some(tools),
            Err(error) if gvisor.is_none() && docker.is_none() && host.is_none() => {
                return Err(error);
            }
            Err(error) => {
                diagnostic::warning!(
                    "this host offers no firecracker runtime: {}",
                    error.report()
                );
                None
            }
        };
        let docker = docker.map(DockerDriver::connect).transpose()?;
        Ok(Self {
            executable,
            guest_assets: assets.map(Arc::new),
            systemd,
            firecracker,
            gvisor,
            docker,
            host,
        })
    }

    pub fn runtime(&self, runtime: Runtime) -> Result<RuntimeConfig> {
        match runtime {
            Runtime::Firecracker => self
                .firecracker
                .clone()
                .map(RuntimeConfig::Firecracker)
                .ok_or_else(|| {
                    Error::unsupported(
                        "this worker does not offer the firecracker runtime, which needs KVM; ask for another one, such as --runtime gvisor",
                    )
                }),
            Runtime::Gvisor => self
                .gvisor
                .clone()
                .map(RuntimeConfig::Gvisor)
                .ok_or_else(|| {
                    Error::unsupported(
                        "this worker does not offer the gvisor runtime; its daemon found no working runsc",
                    )
                }),
            Runtime::Docker => Ok(RuntimeConfig::Docker(self.docker()?.settings.clone())),
            Runtime::Host => self.host.clone().map(RuntimeConfig::Host).ok_or_else(|| {
                Error::unsupported(
                    "this worker does not offer the host runtime; start its daemon with --allow-host-runtime",
                )
            }),
        }
    }

    pub fn guest_assets(&self) -> Result<&GuestAssets> {
        self.guest_assets
            .as_deref()
            .ok_or_else(|| Error::unsupported("this host has no guest asset bundle"))
    }

    pub fn docker(&self) -> Result<&DockerDriver> {
        self.docker.as_ref().ok_or_else(|| {
            Error::unsupported("this worker is not configured for the docker runtime")
        })
    }

    pub fn engine(&self) -> Result<&Engine> {
        Ok(&self.docker()?.engine)
    }

    pub fn runtimes(&self) -> BTreeSet<Runtime> {
        let mut runtimes = BTreeSet::new();
        if self.firecracker.is_some() {
            runtimes.insert(Runtime::Firecracker);
        }

        if self.gvisor.is_some() {
            runtimes.insert(Runtime::Gvisor);
        }

        if self.docker.is_some() {
            runtimes.insert(Runtime::Docker);
        }

        if self.host.is_some() {
            runtimes.insert(Runtime::Host);
        }
        runtimes
    }
}

impl DockerDriver {
    fn connect(settings: Docker) -> Result<Self> {
        let engine = Engine::connect(&settings.socket)
            .and_then(|engine| engine.ping().map(|()| engine))
            .map_err(|error| {
                Error::internal(format!(
                    "docker engine at {} is unreachable",
                    settings.socket.display()
                ))
                .with_source(error)
            })?;
        Ok(Self { settings, engine })
    }
}
