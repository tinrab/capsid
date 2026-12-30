use std::{
    collections::{BTreeMap, BTreeSet},
    mem,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use capsid_artifact::{ImageCache, Kept, Needed};
use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::restore::find_manifest;
use capsid_core::{Category, sync};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{Entries, StateRoot};
use capsid_model::{
    AttemptId, CheckpointId, Instance, ObservedState, PendingReason, Runtime, StartupStage,
    checkpoint::{Artifact, Attached},
    image::{Image, ObjectSpec, RuntimeImage},
    load::PreparedImage,
};
use capsid_preparation::{BuilderConcurrency, DiskMaker, install_assets};
use capsid_protocol::{ContentDigest, reason};
use capsid_runtime::{Drivers, docker, firecracker::VmFiles, gvisor};
use capsid_worker_journal::WorkerJournal;

use crate::{Host, HostBudget};

// How soon a worker tries again to get an image that no instance waits for.
const AWAITED_RETRY_INTERVAL: Duration = Duration::from_mins(1);

// What a worker has yet to do before an instance can start from its image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    Blobs,

    // The disk that VMs boot of it.
    Disk,
}

// How much of the host its images may take.
#[derive(Debug, Clone, Copy, Default)]
pub struct ImageOptions {
    // `None` keeps the limit that was set last.
    pub limit_bytes: Option<u64>,

    // How many disks are made at once.
    pub builders: BuilderConcurrency,
}

// Takes in the files that VMs boot.
pub fn prepare_images(host: &mut Host) -> Result<()> {
    let root = &host.root;
    ImageCache::create(root, host.images.limit_bytes)?;
    if let Some(assets) = &mut host.drivers.guest_assets {
        install_assets(root, Arc::make_mut(assets))?;
    }
    Ok(())
}

// The images on this worker, in the forms that its runtimes start from.
#[derive(Clone)]
pub struct WorkerImages {
    root: StateRoot,

    drivers: Drivers,

    budget: HostBudget,

    cache: ImageCache,

    disks: DiskMaker,

    // How the attempts end whose disk couldn't be made.
    failures: Arc<Mutex<BTreeMap<AttemptId, ObservedState>>>,

    // Why the host can't take an image at the moment.
    shortages: Arc<Mutex<BTreeMap<ContentDigest, PendingReason>>>,

    // The images to have before an instance needs them, with why the last try to
    // get one failed.
    awaited: Arc<Mutex<BTreeMap<RuntimeImage, Option<Failure>>>>,
}

struct Failure {
    at: Instant,

    reason: String,
}

impl WorkerImages {
    pub(crate) fn new(root: &StateRoot, drivers: &Drivers, budget: &HostBudget) -> Self {
        Self {
            root: root.clone(),
            drivers: drivers.clone(),
            budget: budget.clone(),
            cache: ImageCache::open(root),
            disks: DiskMaker::new(root, drivers),
            failures: Arc::default(),
            shortages: Arc::default(),
            awaited: Arc::default(),
        }
    }

    pub fn cache(&self) -> &ImageCache {
        &self.cache
    }

    // `None` once the instance can start, and for one that can't run here at
    // all, which its launch then says.
    pub fn missing(
        &self,
        instance: &Instance,
        restore: Option<CheckpointId>,
    ) -> Result<Option<Missing>> {
        if self.drivers.runtime(instance.spec.runtime).is_err()
            || self.has_own_files(instance, restore)?
        {
            return Ok(None);
        }
        self.lacks(&RuntimeImage::of(&instance.spec))
    }

    // Whether the instance starts from files that don't come from the image.
    fn has_own_files(&self, instance: &Instance, restore: Option<CheckpointId>) -> Result<bool> {
        Ok(match instance.spec.runtime {
            Runtime::Firecracker => self
                .captured_files(restore)?
                .is_some_and(|files| files.application.path.is_file()),
            Runtime::Host => self.root.instance(instance.id).host_root().try_exists()?,
            Runtime::Gvisor | Runtime::Docker => false,
        })
    }

    // What there is to do before any instance can start from the image. The
    // supervisors of the runtimes but Firecracker make their form of it.
    fn lacks(&self, needed: &RuntimeImage) -> Result<Option<Missing>> {
        let RuntimeImage { image, runtime } = needed;
        let made = match runtime {
            Runtime::Firecracker => self.disks.find(image)?.is_some(),
            Runtime::Gvisor => gvisor::image_root(&self.root, image).try_exists()?,
            Runtime::Docker => docker::is_loaded(&self.root, image),
            Runtime::Host => false,
        };
        if made || fault::simulated(&self.root) {
            return Ok(None);
        }

        let image = self.cache.find(image)?;
        if image.is_none_or(|image| !self.cache.pieces().missing(&image).is_empty()) {
            return Ok(Some(Missing::Blobs));
        }
        Ok((*runtime == Runtime::Firecracker).then_some(Missing::Disk))
    }

    // Takes the images that the leader wants here before an instance needs them.
    pub fn expect(&self, images: BTreeSet<RuntimeImage>) {
        let mut awaited = sync::lock(&self.awaited);
        let mut before = mem::take(&mut *awaited);
        *awaited = images
            .into_iter()
            .map(|image| {
                let failure = before.remove(&image).flatten();
                (image, failure)
            })
            .collect();
    }

    // An awaited image that isn't ready and that no transfer brings.
    pub fn next_awaited(
        &self,
        fetched: impl Fn(&ContentDigest) -> bool,
    ) -> Result<Option<RuntimeImage>> {
        for (image, failure) in &*sync::lock(&self.awaited) {
            let rests = failure
                .as_ref()
                .is_some_and(|failure| failure.at.elapsed() < AWAITED_RETRY_INTERVAL);
            if !rests && !fetched(&image.image) && self.lacks(image)?.is_some() {
                return Ok(Some(image.clone()));
            }
        }
        Ok(None)
    }

    // Keeps why an awaited image couldn't be got ready. One that others keep from
    // it for a moment is no failure.
    pub fn note(&self, image: &RuntimeImage, error: Option<&Error>) {
        if let Some(failure) = sync::lock(&self.awaited).get_mut(image) {
            *failure = error.filter(|error| !error.is_busy()).map(|error| Failure {
                at: Instant::now(),
                reason: reason::of(error),
            });
        }
    }

    // The awaited images that are ready or that couldn't be got ready.
    pub fn prepared(&self) -> Result<Vec<PreparedImage>> {
        let mut prepared = Vec::new();
        for (image, failure) in &*sync::lock(&self.awaited) {
            let failure = failure.as_ref().map(|failure| failure.reason.clone());
            if failure.is_some() || self.lacks(image)?.is_none() {
                prepared.push(PreparedImage {
                    image: image.clone(),
                    failure,
                });
            }
        }
        Ok(prepared)
    }

    // The files that the checkpoint's VM ran from, once its manifest is here.
    fn captured_files(&self, checkpoint: Option<CheckpointId>) -> Result<Option<VmFiles>> {
        let Some(checkpoint) = checkpoint else {
            return Ok(None);
        };
        let manifest = find_manifest(&self.root, checkpoint)?;
        Ok(manifest.and_then(|manifest| match manifest.attached {
            Attached::Firecracker {
                kernel,
                runtime_disk,
                application,
            } => Some(VmFiles {
                kernel: self.object(kernel),
                runtime_disk: self.object(runtime_disk),
                application: self.object(application),
            }),
            Attached::Gvisor => None,
        }))
    }

    fn object(&self, file: Artifact) -> capsid_runtime::Artifact {
        self.cache.artifact(&ObjectSpec {
            digest: file.digest,
            bytes: file.size_bytes,
        })
    }

    // What a VM of the image runs from: this release's kernel and agent with
    // the disk made here, or what its checkpoint was captured with.
    pub(crate) fn vm_files(
        &self,
        image: &ContentDigest,
        restore: Option<CheckpointId>,
    ) -> Result<VmFiles> {
        let assets = self.drivers.guest_assets()?;
        let Some(checkpoint) = restore else {
            let disk = self
                .disks
                .find(image)?
                .ok_or_else(|| Error::not_found("the disk of the image is gone"))?;
            return Ok(assets.vm_files(disk));
        };
        let files = self
            .captured_files(Some(checkpoint))?
            .ok_or_else(|| Error::corrupt("the checkpoint doesn't say what its VM ran from"))?;
        assets.check_guest(&files)?;
        for (what, file) in [
            ("kernel", &files.kernel),
            ("guest agent", &files.runtime_disk),
            ("disk of the image", &files.application),
        ] {
            if !file.path.is_file() {
                return Err(Error::conflict(format!(
                    "this worker lacks the {what} that the checkpoint was captured with"
                )));
            }
        }
        Ok(files)
    }

    // What a VM runs from that opens the files of an ended attempt: this
    // release's kernel and agent with the disk that the attempt had.
    pub(crate) fn management_files(&self, instance: &Instance) -> Result<VmFiles> {
        match self.attached_files(instance.attempt)? {
            Some(files) => Ok(self.drivers.guest_assets()?.vm_files(files.application)),
            None => self.vm_files(&instance.spec.image, None),
        }
    }

    // The files that the attempt's VM was started from.
    fn attached_files(&self, attempt: AttemptId) -> Result<Option<VmFiles>> {
        let supervisor = self.root.attempt(attempt).supervisor();
        let config: Option<SupervisorConfig> = capsid_host::read_json_optional(&supervisor)?;
        Ok(config.and_then(|config| config.vm_files))
    }

    // Makes room for what `image` adds here to start an instance.
    pub fn make_room(&self, image: &Image, runtime: Runtime) -> Result<()> {
        let missing = self.cache.pieces().missing(image);
        let fetched_bytes: u64 = missing.iter().map(|blob| blob.bytes).sum();
        let (made_bytes, scratch_bytes) = match runtime {
            Runtime::Firecracker => {
                let disk = DiskMaker::disk_bytes(image);
                (disk, DiskMaker::needs(image).disk_bytes - disk)
            }
            Runtime::Gvisor => (image.expanded_bytes(), 0),
            Runtime::Docker | Runtime::Host => (0, 0),
        };
        let needed = Needed {
            kept_bytes: fetched_bytes + made_bytes,
            scratch_bytes,
        };
        let made = self.cache.make_room(needed, || self.kept());
        // With nothing to fetch, `make_disk` comes next and finds out itself.
        if made.is_err() || !missing.is_empty() {
            self.note_shortage(image.id(), made.as_ref().err());
        }
        made
    }

    fn note_shortage(&self, image: &ContentDigest, error: Option<&Error>) {
        let reason = error.and_then(|error| match error.category() {
            Category::StorageFull => Some(PendingReason::DiskCapacity),
            _ => error.pending(),
        });
        let mut shortages = sync::lock(&self.shortages);
        match reason {
            Some(reason) => shortages.insert(image.clone(), reason),
            None => shortages.remove(image),
        };
    }

    // What the host lacks for the image, if the last try to get it ready found
    // too little.
    pub(crate) fn shortage(&self, image: &ContentDigest) -> Option<PendingReason> {
        sync::lock(&self.shortages).get(image).copied()
    }

    // Makes the disk of an image whose blobs are here. Unless the host only
    // lacks room for that now, a failure ends the attempts that wait for it.
    pub async fn make_disk(&self, image: &Image) -> Result<()> {
        let id = image.id();
        let reserved = self.budget.reserve(DiskMaker::needs(image));
        self.note_shortage(id, reserved.as_ref().err());
        let _room = reserved?;
        let made = self.disks.make(image).await;
        match &made {
            Err(error) if error.category() == Category::StorageFull => {
                self.note_shortage(id, Some(error));
            }
            Err(error) => self.fail(id, error)?,
            Ok(()) => {}
        }
        made
    }

    fn fail(&self, image: &ContentDigest, error: &Error) -> Result<()> {
        let instances = self.instances()?;
        let mut failures = sync::lock(&self.failures);
        failures.retain(|attempt, _| {
            instances
                .iter()
                .any(|instance| instance.attempt == *attempt)
        });
        for instance in instances {
            if instance.spec.image == *image
                && instance.spec.runtime == Runtime::Firecracker
                && matches!(instance.observed, ObservedState::Pending { .. })
            {
                failures.insert(
                    instance.attempt,
                    ObservedState::Failed {
                        category: error.typed_category(),
                        stage: StartupStage::Preparation,
                        reason: reason::of(error),
                    },
                );
            }
        }
        Ok(())
    }

    // How the attempt ends, if its disk couldn't be made.
    pub fn failure(&self, attempt: AttemptId) -> Option<ObservedState> {
        sync::lock(&self.failures).get(&attempt).cloned()
    }

    // Removes the files that nothing here names.
    pub fn sweep(&self) -> Result<()> {
        self.cache.sweep(|| {
            let kept = self.kept()?;
            sync::lock(&self.shortages).retain(|image, _| kept.images.contains(image));
            Ok(kept)
        })
    }

    fn instances(&self) -> Result<Vec<Instance>> {
        let journal = WorkerJournal::open(&self.root.worker_db())?;
        Ok(journal.list_execution_instances()?)
    }

    fn kept(&self) -> Result<Kept> {
        let mut kept = Kept::default();
        if let Some(assets) = &self.drivers.guest_assets {
            for own in [&assets.kernel, &assets.runtime_disk, &assets.builder_disk] {
                kept.objects.insert(own.digest.clone());
            }
        }

        for (id, _) in capsid_host::named_entries(&self.root.checkpoints(), Entries::Skip)? {
            keep_files(&mut kept.objects, self.captured_files(Some(id))?);
        }

        for awaited in sync::lock(&self.awaited).keys() {
            kept.images.insert(awaited.image.clone());
            if self.lacks(awaited)?.is_some() {
                kept.reading.insert(awaited.image.clone());
            }
        }

        for instance in self.instances()? {
            if instance.observed == ObservedState::Removed {
                continue;
            }

            let image = &instance.spec.image;
            kept.images.insert(image.clone());
            if self.missing(&instance, None)?.is_some() {
                kept.reading.insert(image.clone());
            }

            // A restored VM may run from a disk that this release wouldn't
            // make, and its next checkpoint names that one again.
            keep_files(&mut kept.objects, self.attached_files(instance.attempt)?);
        }
        Ok(kept)
    }
}

fn keep_files(objects: &mut BTreeSet<ContentDigest>, files: Option<VmFiles>) {
    let files = files.into_iter();
    objects.extend(files.flat_map(|files| {
        [files.kernel, files.runtime_disk, files.application].map(|file| file.digest)
    }));
}
