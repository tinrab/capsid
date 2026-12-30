mod bundle;
mod launcher;
mod trial;

use std::{
    collections::BTreeMap,
    fs::{self, File},
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use capsid_core::{ErrorReport as _, diagnostic, files};
use capsid_host::{StateRoot, net::bind_std_socket_for};
use capsid_model::{InstanceId, RuntimeMode, checkpoint::Programs};
use capsid_protocol::{
    ContentDigest,
    boot::{BOOT_FILE, Network, Platform, host_socket},
    ports,
};
use serde::{Deserialize, Serialize};

pub(crate) use self::launcher::{SAVE_REQUEST, THAW_REQUEST};
pub use self::{
    launcher::{SaveResult, StillRequest, StillResult, init, launch, save},
    trial::try_saving,
};
use crate::{
    Error, LaunchSpec, Result, boot_config,
    gpu::{self, Assignment},
    guest_user,
    host::Host,
    reset_channel,
};

const PROGRAM: &str = "runsc";

const CONTAINER: &str = "sandbox";

// Beside `runsc`: the programs that it starts, and what Nix puts a script in
// front of.
const PROGRAMS: &str = "gvisor-bin";

const WRAPPED: &str = ".runsc-wrapped";

// The files that `runsc` saves a sandbox in: its memory, its kernel, and where
// in the memory each page belongs.
pub const PAGES: &str = "pages.img";

pub const KERNEL: &str = "checkpoint.img";

pub const PAGE_INDEX: &str = "pages_meta.img";

pub const STATE_FILES: [&str; 3] = [PAGES, KERNEL, PAGE_INDEX];

// What every program that uses a GPU opens besides the GPU itself.
pub const CONTROL_NODES: [&str; 3] = ["/dev/nvidiactl", "/dev/nvidia-uvm", "/dev/nvidia-uvm-tools"];

// The gVisor runtime's settings: the `runsc` that starts sandboxes and the
// guest agent that runs as their first process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Gvisor {
    pub runsc: PathBuf,

    pub agent: PathBuf,

    // What they were when the daemon started; what one sandbox saved, only the
    // same programs restore.
    pub runsc_digest: ContentDigest,

    pub agent_digest: ContentDigest,

    // Whether checkpoints of its sandboxes work here.
    pub saves: bool,
}

impl Gvisor {
    pub fn locate() -> Option<PathBuf> {
        capsid_host::find_executable(PROGRAM)
    }

    // Finds out what this host's gVisor can do, in `trial`, which it empties.
    pub fn create(runsc: PathBuf, agent: PathBuf, mode: RuntimeMode, trial: &Path) -> Result<Self> {
        let saves = mode == RuntimeMode::Jailed
            && try_saving(&runsc, &agent, trial)
                .inspect_err(|error| {
                    diagnostic::warning!(
                        "sandboxes in gVisor can't sleep or have checkpoints here: {}",
                        error.report()
                    );
                })
                .is_ok();
        Ok(Self {
            runsc_digest: programs_digest(&runsc)?,
            agent_digest: ContentDigest::read(&mut File::open(&agent)?)?,
            runsc,
            agent,
            saves,
        })
    }

    pub fn programs(&self) -> Programs {
        Programs::Gvisor {
            runsc: self.runsc_digest.clone(),
            agent: self.agent_digest.clone(),
        }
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

// By content, since not every build of `runsc` tells its version.
fn programs_digest(runsc: &Path) -> Result<ContentDigest> {
    let runsc = fs::canonicalize(runsc)?;
    let mut programs = capsid_host::sorted_entries(&runsc.with_file_name(PROGRAMS))?;
    programs.push(runsc.with_file_name(WRAPPED));
    programs.push(runsc);
    let mut digests = BTreeMap::new();
    for program in programs {
        if program.is_file()
            && let Some(name) = program.file_name()
        {
            let digest = ContentDigest::read(&mut File::open(&program)?)?;
            digests.insert(name.to_string_lossy().into_owned(), digest);
        }
    }
    Ok(ContentDigest::of(&serde_json::to_vec(&digests)?))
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

    // Where the launcher writes down how full it is.
    pub usage: PathBuf,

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
                    usage: state.volume(mount.volume).usage(),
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

    // Where the sandbox's state goes when it is saved.
    pub fn saved(&self) -> PathBuf {
        self.directory.join("saved")
    }

    pub fn save_result(&self) -> PathBuf {
        self.directory.join("save-result.json")
    }

    pub fn still_request(&self) -> PathBuf {
        self.directory.join("still-request.json")
    }

    pub fn still_result(&self) -> PathBuf {
        self.directory.join("still-result.json")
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

// Where a worker keeps an image that it unpacked for gVisor, until nothing on
// the worker uses it and the cache needs room.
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
    // A restore looks for every file that the sandbox knew, and the worker
    // listens here only once the sandbox runs.
    bind_std_socket_for(
        &host_socket(&channel, ports::GUEST_API),
        guest_user(launch.mode),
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
