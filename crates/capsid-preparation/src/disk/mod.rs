mod builder_vm;
mod room;

use std::{path::PathBuf, str::FromStr, thread, time::Duration};

pub use builder_vm::run_maker;
use capsid_artifact::ImageCache;
use capsid_core::{ErrorReport, diagnostic, files, throttle::Every};
use capsid_error::{Error, Result};
use capsid_host::{
    Entries, ImageWorkDir, StateRoot,
    systemd::{UnitLimits, Units},
};
use capsid_model::{
    AttemptId, RuntimeMode,
    image::{Image, ObjectSpec},
};
use capsid_placement::reservation::Reservations;
use capsid_protocol::{ContentDigest, image::ImageFailure};
use capsid_runtime::{
    Artifact, Drivers,
    firecracker::{APPLICATION_DISK, Firecracker, JAIL_ROOT},
};
use capsid_task::{Invocation, Placement, Task, spawn_helper};
use room::Disks;
use serde::{Deserialize, Serialize};
use tokio::{task, time};

const GUEST_MEMORY_MIB: u64 = 1024;

const VCPUS: u64 = 2;

// The guest's memory plus the VMM's own.
const UNIT_MEMORY_MIB: u64 = GUEST_MEMORY_MIB + 128;

const UNIT_TASKS: u64 = 64;

const POLL_INTERVAL: Duration = Duration::from_millis(100);

// How often a wait asks systemd whether the helper still runs.
const UNIT_CHECK_INTERVAL: Duration = Duration::from_secs(2);

// How many disks a worker makes at once.
#[derive(Debug, Clone, Copy)]
pub struct BuilderConcurrency(u8);

impl BuilderConcurrency {
    const MAX: u8 = 4;

    pub fn get(self) -> usize {
        self.0.into()
    }
}

impl Default for BuilderConcurrency {
    fn default() -> Self {
        Self(2)
    }
}

impl FromStr for BuilderConcurrency {
    type Err = Error;

    fn from_str(value: &str) -> Result<Self, Error> {
        match value.parse::<u8>() {
            Ok(limit @ 1..=Self::MAX) => Ok(Self(limit)),
            _ => Err(Error::invalid(format!(
                "builder concurrency must be 1..={}",
                Self::MAX
            ))),
        }
    }
}

// What the helper that runs one builder VM reads.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    image: Image,

    mode: RuntimeMode,

    firecracker: Firecracker,

    kernel: Artifact,

    builder_disk: Artifact,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Outcome {
    Made { disk: ObjectSpec },
    Failed { failure: ImageFailure },
}

// Makes the disks that this worker's VMs boot images from, each in a VM of its
// own, since the files in an image are a stranger's.
#[derive(Clone)]
pub struct DiskMaker {
    root: StateRoot,

    drivers: Drivers,
}

impl DiskMaker {
    pub fn new(root: &StateRoot, drivers: &Drivers) -> Self {
        Self {
            root: root.clone(),
            drivers: drivers.clone(),
        }
    }

    fn builder(&self) -> Result<&Artifact> {
        Ok(&self.drivers.guest_assets()?.builder_disk)
    }

    // The disk of the image, if this release made it here.
    pub fn find(&self, image: &ContentDigest) -> Result<Option<Artifact>> {
        ImageCache::open(&self.root).disk(image, &self.builder()?.digest)
    }

    // What `make` takes of the host while it runs.
    pub fn needs(image: &Image) -> Reservations {
        Reservations {
            memory_mib: UNIT_MEMORY_MIB,
            disk_bytes: Disks::of(image).bytes(),
            ..Reservations::default()
        }
    }

    // The most that the disk of the image takes.
    pub fn disk_bytes(image: &Image) -> u64 {
        Disks::of(image).output
    }

    // Makes the disk of an image whose blobs are here. The VM ends when nobody
    // waits for this any longer.
    pub async fn make(&self, image: &Image) -> Result<()> {
        let firecracker = self.drivers.firecracker.clone();
        let (Some(firecracker), Some(units)) = (firecracker, &self.drivers.systemd) else {
            return Err(Error::unsupported(
                "this worker does not offer the firecracker runtime",
            ));
        };
        let assets = self.drivers.guest_assets()?;
        let job = Job {
            image: image.clone(),
            mode: capsid_host::runtime_mode()?,
            firecracker,
            kernel: assets.kernel.clone(),
            builder_disk: assets.builder_disk.clone(),
        };
        let work = Work::create(&self.root, units)?;
        capsid_host::atomic_json(&work.directory.request(), &job)?;
        let task = Task::MakeImageDisk { id: work.id };
        task::block_in_place(|| {
            spawn_helper(
                &self.drivers.executable,
                &Invocation::new(&self.root, task),
                Placement::Unit {
                    units,
                    attempt: work.id,
                    limits: UnitLimits {
                        memory_mib: UNIT_MEMORY_MIB,
                        granted_mib: UNIT_MEMORY_MIB,
                        vcpus: VCPUS,
                        tasks: UNIT_TASKS,
                        stop_grace_ms: 0,
                    },
                },
            )
        })?;
        match work.wait().await? {
            Outcome::Made { disk } => {
                let made = vm_directory(&self.root, job.mode, work.id).join(APPLICATION_DISK);
                ImageCache::open(&self.root).publish_disk(
                    image.id(),
                    &job.builder_disk.digest,
                    &disk,
                    &made,
                )
            }
            Outcome::Failed { failure } => Err(failure.into()),
        }
    }
}

// The directory and the unit of one builder, which go with this value.
struct Work {
    root: StateRoot,

    units: Units,

    id: AttemptId,

    directory: ImageWorkDir,
}

impl Work {
    fn create(root: &StateRoot, units: &Units) -> Result<Self> {
        let id = AttemptId::new();
        let directory = root.image_work_of(id);
        files::private_directory(&root.image_work())?;
        files::private_directory(&directory)?;
        Ok(Self {
            root: root.clone(),
            units: units.clone(),
            id,
            directory,
        })
    }

    // Waits for the helper, which keeps the deadline itself.
    async fn wait(&self) -> Result<Outcome> {
        let result = self.directory.result();
        let mut check = Every::new(UNIT_CHECK_INTERVAL);
        loop {
            // The result is there before the unit ends.
            let ended = check.due() && task::block_in_place(|| self.units.is_inactive(self.id))?;
            if let Some(outcome) = capsid_host::read_json_optional(&result)? {
                return Ok(outcome);
            }

            if ended {
                return Err(Error::internal("the builder VM ended without a result"));
            }

            time::sleep(POLL_INTERVAL).await;
        }
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        let (root, units, id) = (self.root.clone(), self.units.clone(), self.id);
        // A VM that still runs takes a while to stop.
        thread::spawn(move || {
            if let Err(error) = remove(&root, Some(&units), id) {
                diagnostic::warning!("removing what builder {id} left: {}", error.report());
            }
        });
    }
}

// Where the VMM finds its files.
fn vm_directory(root: &StateRoot, mode: RuntimeMode, id: AttemptId) -> PathBuf {
    match mode {
        RuntimeMode::Jailed => root.jail(id).join(JAIL_ROOT),
        RuntimeMode::Confined => root.image_work_of(id).vm(),
    }
}

// Ends what a daemon that is gone left running for its images. Whoever needs it
// starts it again.
pub fn sweep_image_work(root: &StateRoot, units: Option<&Units>) -> Result<()> {
    for (id, _) in capsid_host::named_entries::<AttemptId>(&root.image_work(), Entries::Skip)? {
        remove(root, units, id)?;
    }
    Ok(())
}

fn remove(root: &StateRoot, units: Option<&Units>, id: AttemptId) -> Result<()> {
    if let Some(units) = units
        && !units.is_inactive(id)?
    {
        units.stop(id)?;
    }

    for directory in [&root.jail(id), &*root.image_work_of(id)] {
        capsid_host::remove_tree(directory)?;
    }
    Ok(())
}
