use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

use capsid_artifact::{ImageCache, Kept};
use capsid_attempt::SupervisorConfig;
use capsid_checkpoint::restore::find_manifest;
use capsid_core::{Category, sync};
use capsid_error::{Error, Result};
use capsid_fault as fault;
use capsid_host::{Entries, StateRoot};
use capsid_model::{
    AttemptId, CheckpointId, Instance, ObservedState, Runtime, StartupStage,
    checkpoint::{Artifact, Attached},
    image::{Image, ObjectSpec},
};
use capsid_preparation::{BuilderConcurrency, DiskMaker, install_assets};
use capsid_protocol::{ContentDigest, reason};
use capsid_runtime::{Drivers, docker, firecracker::VmFiles, gvisor};
use capsid_worker_journal::WorkerJournal;

use crate::{Host, HostBudget};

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
        let runtime = instance.spec.runtime;
        if fault::simulated(&self.root)
            || self.drivers.runtime(runtime).is_err()
            || self.is_made(instance, restore)?
        {
            return Ok(None);
        }

        let image = self.cache.find(&instance.spec.image)?;
        if image.is_none_or(|image| !self.cache.missing_blobs(&image).is_empty()) {
            return Ok(Some(Missing::Blobs));
        }
        Ok((runtime == Runtime::Firecracker).then_some(Missing::Disk))
    }

    // Whether the image is here in the form that the runtime starts from. The
    // supervisors of the other runtimes make theirs themselves.
    fn is_made(&self, instance: &Instance, restore: Option<CheckpointId>) -> Result<bool> {
        let image = &instance.spec.image;
        Ok(match instance.spec.runtime {
            Runtime::Firecracker => {
                self.disks.find(image)?.is_some()
                    || self
                        .captured_files(restore)?
                        .is_some_and(|files| files.application.path.is_file())
            }
            Runtime::Gvisor => gvisor::image_root(&self.root, image).try_exists()?,
            Runtime::Docker => docker::is_loaded(&self.root, image),
            Runtime::Host => self.root.instance(instance.id).host_root().try_exists()?,
        })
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

    // Makes room for what `image` adds here to start an instance.
    pub fn make_room(&self, image: &Image, runtime: Runtime) -> Result<()> {
        let missing = self.cache.missing_blobs(image);
        let fetched: u64 = missing.iter().map(|blob| blob.bytes).sum();
        let made = match runtime {
            Runtime::Firecracker => DiskMaker::needs(image).disk_bytes,
            Runtime::Gvisor => image.expanded_bytes(),
            Runtime::Docker | Runtime::Host => 0,
        };
        self.cache.make_room(fetched + made, &self.kept()?)
    }

    // Makes the disk of an image whose blobs are here. Unless the host only
    // lacks room for that now, a failure ends the attempts that wait for it.
    pub async fn make_disk(&self, image: &Image) -> Result<()> {
        let _room = self.budget.reserve(DiskMaker::needs(image))?;
        let made = self.disks.make(image).await;
        if let Err(error) = &made
            && error.category() != Category::StorageFull
        {
            self.fail(image.id(), error)?;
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
        self.cache.sweep(&self.kept()?)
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
            let supervisor = self.root.attempt(instance.attempt).supervisor();
            let config: Option<SupervisorConfig> = capsid_host::read_json_optional(&supervisor)?;
            keep_files(&mut kept.objects, config.and_then(|config| config.vm_files));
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
