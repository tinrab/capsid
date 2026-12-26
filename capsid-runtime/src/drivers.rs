use std::{collections::BTreeSet, path::PathBuf};

use capsid_core::{ErrorReport, diagnostic};
use capsid_host::systemd::Units;
use capsid_model::{Runtime, RuntimeMode};

use crate::{
    Error, Result, RuntimeConfig,
    docker::{Docker, Engine},
    firecracker::{Firecracker, Guest},
    gvisor::Gvisor,
    host::Host,
};

// What a host takes from its guest asset bundle to run guests: the agent that
// gVisor, Docker, and host instances mount, the kernel and runtime disk that
// its Firecracker guests must boot, and the fingerprint it reports.
#[derive(Debug, Clone)]
pub struct GuestAssets {
    pub agent: PathBuf,

    pub guest: Guest,

    pub fingerprint: String,
}

// The runtimes this process can drive and the executable it starts helpers from.
#[derive(Clone)]
pub struct Drivers {
    pub executable: PathBuf,

    // The fingerprint of the guest asset bundle, when the host has one.
    pub guest_assets: Option<String>,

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
    // A host with another runtime may lack Firecracker; any other host needs
    // it.
    pub fn discover(
        executable: PathBuf,
        mode: RuntimeMode,
        assets: Option<&GuestAssets>,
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
                assets
                    .ok_or_else(|| {
                        Error::invalid(
                            "the firecracker runtime needs a guest asset bundle; start the daemon with --guest-assets",
                        )
                    })
                    .and_then(|assets| Firecracker::locate(assets.guest.clone(), mode)),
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
            guest_assets: assets.map(|assets| assets.fingerprint.clone()),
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
