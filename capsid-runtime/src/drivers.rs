use std::{collections::BTreeSet, path::PathBuf};

use capsid_model::{Isolation, Runtime};

use crate::{
    Error, Firecracker, Host, Result, RuntimeConfig,
    docker::{Docker, Engine},
};

// The runtimes this process can drive and the executable it starts helpers from.
#[derive(Clone)]
pub struct Drivers {
    pub executable: PathBuf,

    pub firecracker: Option<Firecracker>,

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
    // A host with Docker or the host runtime may lack Firecracker; any
    // other host needs it.
    pub fn discover(
        executable: PathBuf,
        docker: Option<Docker>,
        host: Option<Host>,
    ) -> Result<Self> {
        if host.is_some() {
            Host::probe()?;
        }

        let firecracker = match Firecracker::locate() {
            Ok(tools) => Some(tools),
            Err(error) if docker.is_none() && host.is_none() => return Err(error),
            Err(_) => None,
        };
        let docker = docker.map(DockerDriver::connect).transpose()?;
        Ok(Self {
            executable,
            firecracker,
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
                    Error::unsupported("this worker is not configured for the firecracker runtime")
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

    pub fn minimum_isolation(&self) -> Isolation {
        self.docker.as_ref().map_or(Isolation::Standard, |docker| {
            docker.settings.minimum_isolation
        })
    }

    pub fn gpus(&self) -> &[String] {
        self.docker
            .as_ref()
            .map_or(&[][..], |docker| docker.settings.gpus.as_slice())
    }

    pub fn gvisor(&self) -> bool {
        self.docker
            .as_ref()
            .is_some_and(|docker| docker.settings.gvisor.is_some())
    }

    pub fn gvisor_gpu(&self) -> bool {
        self.docker
            .as_ref()
            .is_some_and(|docker| docker.settings.gvisor_gpu.is_some())
    }

    pub fn runtimes(&self) -> BTreeSet<Runtime> {
        let mut runtimes = BTreeSet::new();
        if self.firecracker.is_some() {
            runtimes.insert(Runtime::Firecracker);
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
