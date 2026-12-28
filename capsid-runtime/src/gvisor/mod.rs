mod bundle;
mod launcher;

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use capsid_core::files;
use capsid_host::StateRoot;
use capsid_model::{InstanceId, RuntimeMode};
use capsid_protocol::{
    ContentDigest,
    boot::{BOOT_FILE, Network, Platform},
};
use serde::{Deserialize, Serialize};

pub(crate) use self::launcher::SAVE_REQUEST;
pub use self::launcher::{Saved, init, launch, save};
use crate::{
    Error, LaunchSpec, Result, boot_config,
    gpu::{self, Assignment},
    host::Host,
    reset_channel,
};

const PROGRAM: &str = "runsc";

const CONTAINER: &str = "sandbox";

// What every program that uses a GPU opens besides the GPU itself.
pub const CONTROL_NODES: [&str; 3] = ["/dev/nvidiactl", "/dev/nvidia-uvm", "/dev/nvidia-uvm-tools"];

// The gVisor runtime's settings: the `runsc` that starts sandboxes and the
// guest agent that runs as their first process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gvisor {
    pub runsc: PathBuf,

    pub agent: PathBuf,
}

impl Gvisor {
    pub fn locate() -> Option<PathBuf> {
        capsid_host::find_executable(PROGRAM)
    }

    // Whether this host can start sandboxes, and the version it would use.
    pub fn probe(runsc: &Path, mode: RuntimeMode) -> Result<String> {
        if mode == RuntimeMode::Confined {
            Host::probe()?;
        }

        let output = Command::new(runsc)
            .arg("--version")
            .stdin(Stdio::null())
            .output()?;
        let text = String::from_utf8_lossy(&output.stdout);
        text.lines()
            .next()
            .and_then(|line| line.strip_prefix("runsc version "))
            .filter(|_| output.status.success())
            .map(str::to_owned)
            .ok_or_else(|| {
                Error::unsupported(format!("{} does not report a version", runsc.display()))
            })
    }
}

// Where a sandbox's own files are kept between its attempts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Writable {
    // An ext4 file that the host formatted, which bounds what the sandbox
    // writes. Only this host mounts it, and no guest kernel ever wrote to it.
    Disk(PathBuf),

    // A directory, for a host without the privilege to mount a disk. Nothing
    // bounds what the sandbox writes there.
    Directory(PathBuf),
}

impl Writable {
    pub fn of(state: &StateRoot, instance: InstanceId, mode: RuntimeMode) -> Self {
        let directory = state.instance(instance);
        match mode {
            RuntimeMode::Jailed => Self::Disk(directory.private_disk()),
            RuntimeMode::Confined => Self::Directory(directory.writable()),
        }
    }
}

// The GPUs of a sandbox: their device nodes, the driver's libraries, and the
// version of the driver's interface to use.
pub struct Gpus {
    pub nodes: Vec<PathBuf>,

    pub libraries: PathBuf,

    pub abi: String,
}

impl Gpus {
    fn of(state: &StateRoot, gpus: &Assignment) -> Option<Self> {
        let minors: Vec<u32> = gpus
            .devices
            .iter()
            .filter_map(|device| device.minor)
            .collect();
        let abi = gpus.abi.clone().filter(|_| !minors.is_empty())?;
        Some(Self {
            nodes: CONTROL_NODES
                .iter()
                .map(PathBuf::from)
                .chain(
                    minors
                        .iter()
                        .map(|minor| format!("/dev/nvidia{minor}").into()),
                )
                .collect(),
            libraries: state.gpu_drivers().join(&gpus.driver),
            abi,
        })
    }
}

pub struct Volume {
    pub backing: PathBuf,

    pub target: String,

    pub read_only: bool,
}

pub struct Dataset {
    // The version to read; without one the sandbox writes a new one, which is
    // kept with its own files.
    pub source: Option<PathBuf>,

    pub target: String,

    pub placement: Placement,
}

// Where `runsc` binds a dataset: at its target, or out of view for the agent
// to assemble, as for a writable version and a new one written inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Placement {
    Target,

    Hidden,
}

// What one attempt's sandbox is made of. The paths below `directory` belong to
// the attempt; the launcher mounts on them in a namespace of its own.
pub struct Sandbox {
    pub runsc: PathBuf,

    pub agent: PathBuf,

    // The unpacked image, which every sandbox of the image on this worker
    // shares and none writes to.
    pub image: PathBuf,

    pub writable: Writable,

    // Volume backing files in the order of the instance's mounts.
    pub volumes: Vec<Volume>,

    pub datasets: Vec<Dataset>,

    pub channel: PathBuf,

    pub directory: PathBuf,

    pub hostname: String,

    pub network: Network,

    pub shared_memory_mib: u32,

    // How much a sandbox that runs containers of its own may keep of them.
    pub containers_mib: Option<u32>,

    pub gpus: Option<Gpus>,
}

impl Sandbox {
    pub fn of(state: &StateRoot, launch: &LaunchSpec<'_>, gvisor: &Gvisor) -> Self {
        Self {
            runsc: gvisor.runsc.clone(),
            agent: gvisor.agent.clone(),
            image: image_root(state, &launch.spec.image),
            writable: Writable::of(state, launch.instance, launch.mode),
            volumes: launch
                .spec
                .mounts
                .iter()
                .map(|mount| Volume {
                    backing: state.volume(mount.volume).data(),
                    target: mount.target.clone(),
                    read_only: mount.read_only,
                })
                .collect(),
            datasets: launch
                .spec
                .datasets
                .iter()
                .map(|mount| Dataset {
                    source: mount
                        .content()
                        .map(|(project, content)| state.dataset_tree(project, &content.manifest)),
                    target: mount.target.clone(),
                    placement: if mount.hidden(&launch.spec.datasets) {
                        Placement::Hidden
                    } else {
                        Placement::Target
                    },
                })
                .collect(),
            channel: state.instance(launch.instance).channel(),
            directory: state.attempt(launch.attempt).gvisor(),
            hostname: launch.spec.name.to_string(),
            network: launch.network,
            shared_memory_mib: launch.spec.resources.shared_memory_mib(),
            containers_mib: launch
                .spec
                .process
                .containers
                .then_some(launch.spec.resources.writable_mib),
            gpus: launch.gpus.and_then(|gpus| Gpus::of(state, gpus)),
        }
    }

    fn root(&self) -> PathBuf {
        self.directory.join("root")
    }

    fn bundle(&self) -> PathBuf {
        self.directory.join("bundle")
    }

    fn runsc_state(&self) -> PathBuf {
        self.directory.join("state")
    }

    fn volume(&self, index: usize) -> PathBuf {
        self.directory.join(format!("volume-{index}"))
    }

    // Where the dataset at `index` of the instance's mounts is written.
    pub fn written_dataset(&self, index: usize) -> PathBuf {
        self.store().join(format!("dataset-{index}"))
    }

    // Where `runsc` writes the sandbox's state when it is saved.
    pub fn saved(&self) -> PathBuf {
        self.directory.join("saved")
    }

    pub fn save_result(&self) -> PathBuf {
        self.directory.join("save-result.json")
    }

    // The state to restore instead of starting the agent, if there is one.
    pub fn restored(&self) -> PathBuf {
        self.directory.join("restored")
    }

    // The directory that holds the writable layer and the agent's state.
    fn store(&self) -> PathBuf {
        match &self.writable {
            Writable::Disk(_) => self.directory.join("disk"),
            Writable::Directory(directory) => directory.clone(),
        }
    }

    fn upper(&self) -> PathBuf {
        self.store().join("upper")
    }

    fn work(&self) -> PathBuf {
        self.store().join("work")
    }

    fn data(&self) -> PathBuf {
        self.store().join("data")
    }

    fn containers(&self) -> PathBuf {
        self.store().join("containers")
    }
}

// Where a worker keeps an image that it unpacked for gVisor. Removing it waits
// until the prepared image and every instance of it are gone.
pub fn image_root(state: &StateRoot, image: &ContentDigest) -> PathBuf {
    state.gvisor_images().join(image.hex())
}

// Where an image is unpacked before it becomes a shared root.
pub fn image_staging(state: &StateRoot, image: &ContentDigest) -> PathBuf {
    state.gvisor_images().join(format!("{}.tmp", image.hex()))
}

// Held while an image is unpacked or removed.
pub fn image_lock(state: &StateRoot, image: &ContentDigest) -> PathBuf {
    state.gvisor_images().join(format!("{}.lock", image.hex()))
}

// Writes the agent's boot file and makes the attempt's directories. The image
// is unpacked and the private disk formatted beforehand.
pub fn prepare(state: &StateRoot, launch: &LaunchSpec<'_>, gvisor: &Gvisor) -> Result<()> {
    let channel = reset_channel(state, launch.instance)?;
    capsid_host::atomic_json(
        &channel.join(BOOT_FILE),
        &boot_config(launch, Platform::Gvisor)?,
    )?;
    let sandbox = Sandbox::of(state, launch, gvisor);
    if sandbox.gpus.is_some()
        && let Some(gpus) = launch.gpus
    {
        gpu::install(state, &gpus.driver)?;
    }

    files::private_directory(&sandbox.directory)?;
    for directory in [
        sandbox.root(),
        sandbox.bundle(),
        sandbox.runsc_state(),
        sandbox.store(),
    ] {
        files::private_directory(&directory)?;
    }

    for index in 0..sandbox.volumes.len() {
        files::private_directory(&sandbox.volume(index))?;
    }

    fs::write(
        sandbox.bundle().join(bundle::CONFIG_FILE),
        serde_json::to_vec(&bundle::config(&sandbox)?)?,
    )?;
    Ok(())
}

#[cfg(test)]
mod tests;
