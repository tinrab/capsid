use std::{
    collections::BTreeMap,
    fs, iter,
    path::{Path, PathBuf},
};

use capsid_attempt::{
    SupervisorConfig,
    keys::{self as handed, Sealed},
};
use capsid_core::{
    IgnoreNotFound, files,
    units::{GIB, MIB, mib},
};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Block, SealedHeader, SealingKey, sealed_length},
};
use capsid_model::{
    CheckpointId,
    checkpoint::{Attached, Manifest, Modified, Purpose, SealedFiles},
    versions,
};
use capsid_protocol::checkpoint::Action;
use capsid_runtime::{
    Process, RuntimeConfig,
    firecracker::{LentMemory, PRIVATE_DISK, volume_disk},
    host,
};
use capsid_transfer::{MANIFEST, inspect_sealed, modified, open_file};

use crate::{
    barrier,
    baseline::Baseline,
    firecracker,
    gate::Gate,
    gvisor, keys,
    layout::{Layout, memory_files},
    ledger::{self, Reservation},
    manifest::{CaptureIntent, compatibility, validate, volume_count},
    opened,
};

const RESERVE_SLACK_BYTES: u64 = 2 * MIB;

// The most that a save copies while its sandbox stands still, where files can't
// share blocks.
const MAX_COPIED_BYTES: u64 = GIB;

// Checks that this supervisor may capture its sandbox and promises the space
// for it, while the sandbox still runs.
pub fn reserve(
    root: &StateRoot,
    config: &SupervisorConfig,
    intent: &CaptureIntent,
) -> Result<Reservation> {
    validate(config)?;
    if intent.instance != config.instance || intent.source_attempt != config.attempt {
        return Err(Error::invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }

    let layout = Layout::of(root, config)?;
    if intent.purpose == Purpose::Save {
        check_copied(root, config, &layout.directory)?;
    }

    let private = DiskSpace::of(&root.instance(config.instance).private_disk())?;
    // The plain memory, the sealed copies, and, unless the checkpoint stays in
    // place, the clones of the disk and the volumes.
    let mut memory = mib(u64::from(config.spec.resources.memory_mib));
    // gVisor saves the files of a sandbox's own containers with its memory.
    if config.spec.process.containers && matches!(config.runtime, RuntimeConfig::Gvisor(_)) {
        memory = memory.saturating_add(private.clone);
    }

    let mut needed = memory
        .saturating_add(sealed_length(memory))
        .saturating_add(private.sealed)
        .saturating_add(RESERVE_SLACK_BYTES);
    if !intent.purpose.in_place() {
        needed = needed.saturating_add(private.clone);
        for (volume, _) in volumes(root, config) {
            let volume = DiskSpace::of(&volume)?;
            needed = needed
                .saturating_add(volume.clone)
                .saturating_add(volume.sealed);
        }
    }
    ledger::reserve(
        root,
        config.project,
        needed,
        vec![
            root.checkpoint(intent.id).into(),
            layout.stage,
            opened::directory(root, intent.id),
        ],
    )
}

// What a disk takes in a checkpoint, which leaves out what the sandbox never
// wrote. It still runs, and may write a little more.
struct DiskSpace {
    clone: u64,

    sealed: u64,
}

impl DiskSpace {
    fn of(disk: &Path) -> Result<Self> {
        let file = open_file(disk)?;
        let length = file.metadata()?.len();
        let data = capsid_host::data_bytes(&file)?;
        let table = sealed_length(length).saturating_sub(length);
        Ok(Self {
            clone: data,
            sealed: data.saturating_add(table),
        })
    }
}

// Refuses a save that would keep its sandbox from running for long, every time.
fn check_copied(root: &StateRoot, config: &SupervisorConfig, directory: &Path) -> Result<()> {
    let private = root.instance(config.instance).private_disk();
    let mut copied = capsid_host::cloned_bytes(&private, directory)?;
    for (volume, _) in volumes(root, config) {
        copied = copied.saturating_add(capsid_host::cloned_bytes(&volume, directory)?);
    }

    if copied > MAX_COPIED_BYTES {
        return Err(Error::unsupported(format!(
            "files can't share blocks on the filesystem of the worker's state directory, so the \
             sandbox would stand still while {} MiB of its disks are copied; Btrfs and XFS can",
            copied.div_ceil(MIB)
        )));
    }
    Ok(())
}

// The volumes the sandbox mounts, with their names in its checkpoint.
fn volumes(root: &StateRoot, config: &SupervisorConfig) -> impl Iterator<Item = (PathBuf, String)> {
    config
        .spec
        .mounts
        .iter()
        .enumerate()
        .map(|(index, mount)| (root.volume(mount.volume).data(), volume_disk(index)))
}

// The running sandbox of a capture.
pub struct Source<'a> {
    pub root: &'a StateRoot,

    pub config: &'a SupervisorConfig,

    pub process: &'a mut Process,

    pub gate: &'a Gate,
}

// What a runtime wrote of its sandbox, which stands still with its disks until
// it is released.
#[derive(Default)]
pub struct Saved {
    // The memory and the state, with their names in the checkpoint.
    pub files: Vec<(PathBuf, String)>,

    pub(crate) lent: Option<LentMemory>,

    // What the memory file holds for pages that are as they were in the
    // sandbox's last checkpoint, if it has only the others.
    pub(crate) unchanged: Option<Block>,
}

impl Source<'_> {
    // Makes the directory that the runtime writes into. This comes before
    // anything stops the guest, so `cancel` has nothing to do without the
    // directory.
    pub fn create_stage(&self) -> Result<PathBuf> {
        let Layout { stage, nobody, .. } = Layout::of(self.root, self.config)?;
        if stage.try_exists()? {
            return Err(Error::conflict(
                "another capture owns the staging directory of this sandbox",
            ));
        }

        files::private_directory(&stage)?;
        if nobody {
            capsid_host::chown_nobody(&stage)?;
        }
        Ok(stage)
    }

    // Stops the guest's applications at the barrier of `checkpoint` and writes
    // the memory and the state into `stage`.
    pub fn save(
        &mut self,
        stage: &Path,
        checkpoint: CheckpointId,
        prepare: Action,
    ) -> Result<Saved> {
        match &self.config.runtime {
            RuntimeConfig::Gvisor(_) => gvisor::save(self, stage, checkpoint, prepare),
            _ => firecracker::save(self, stage, checkpoint, prepare, None),
        }
    }

    // Lets a sandbox that `save` stopped, or left somewhere on the way there,
    // go on.
    pub fn release(&mut self, checkpoint: CheckpointId, captured: bool) -> Result<()> {
        match &self.config.runtime {
            RuntimeConfig::Gvisor(_) => self.process.thaw()?,
            _ => firecracker::go_on(self)?,
        }

        let cancel = Action::Cancel {
            checkpoint,
            captured,
        };
        match barrier::end(self.root, self.config, &cancel, self.gate) {
            // A guest that refused to stop has no barrier.
            Err(error) if error.is_not_found() => Ok(()),
            ended => ended,
        }
    }

    // Lets the sandbox go on after a capture failed.
    pub fn cancel(&mut self, checkpoint: CheckpointId) -> Result<()> {
        if !Layout::of(self.root, self.config)?.stage.try_exists()? {
            return Ok(());
        }

        self.release(checkpoint, false)
    }
}

// What a capture took from the sandbox, which needs that no longer to finish.
pub struct Staged {
    key: SealingKey,

    // It names no sealed files yet.
    manifest: Manifest,

    stage: PathBuf,

    // With the disks among its files.
    saved: Saved,

    // The sandbox's last checkpoint, if this host knows it.
    baseline: Option<Baseline>,
}

// Captures the sandbox into the space that `reserve` promised. One that keeps
// running does so from here on, and forks of a kept checkpoint can start.
//
// `baseline` is what the sandbox was last captured into or restored from. It
// serves one capture, successful or not: a VMM then counts changes from a new
// one.
pub fn stage(
    source: &mut Source<'_>,
    intent: &CaptureIntent,
    baseline: Option<Baseline>,
) -> Result<Staged> {
    let (root, config) = (source.root, source.config);
    let destination = root.checkpoint(intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let key = handed::handed_over(root, config.attempt, Sealed::Checkpoint(intent.id))?;
    let mut manifest = describe(root, config, intent)?;
    files::private_directory(&destination)?;
    let stage = source.create_stage()?;
    let mut saved = save(source, &stage, intent, baseline.as_ref())?;

    let disk = (
        root.instance(config.instance).private_disk(),
        PRIVATE_DISK.to_owned(),
    );
    if intent.purpose.in_place() {
        saved.files.push(disk);
        manifest.left_volumes = left_volumes(root, config)?;
    } else {
        let disks = iter::once(disk).chain(volumes(root, config));
        saved.files.extend(clone_disks(&stage, disks)?);
    }

    // What the checkpoint keeps is staged, so a sandbox that goes on can run
    // while it is sealed.
    if intent.keep_running {
        source.release(intent.id, true)?;
    }

    // Only restores and forks of a kept checkpoint follow soon, so no other
    // keeps its plaintext.
    if intent.purpose == Purpose::Kept {
        let opened = opened::keep(root, &manifest, &saved.files)?;
        for (file, name) in &mut saved.files {
            *file = opened.join(name);
        }
    }
    Ok(Staged {
        key,
        manifest,
        stage,
        saved,
        baseline,
    })
}

fn save(
    source: &mut Source<'_>,
    stage: &Path,
    intent: &CaptureIntent,
    baseline: Option<&Baseline>,
) -> Result<Saved> {
    let vm = matches!(source.config.runtime, RuntimeConfig::Firecracker(_));
    let page_cache = intent
        .page_cache
        .unwrap_or(source.config.spec.checkpoint.page_cache);
    let prepare = Action::Prepare {
        checkpoint: intent.id,
        notice: intent.purpose.notice(),
        flush: intent.purpose.in_place(),
        // The kernel of a gVisor sandbox can't be asked to.
        drop_cache: vm && page_cache.dropped(intent.keep_running),
    };
    if !vm {
        return source.save(stage, intent.id, prepare);
    }

    let lending = firecracker::Lending {
        // Restores of a kept checkpoint need all of the memory at once.
        baseline: baseline.filter(|_| intent.purpose == Purpose::Save),
    };
    firecracker::save(source, stage, intent.id, prepare, Some(lending))
}

impl Staged {
    // Makes the checkpoint of what was captured, sealed under the key the worker
    // handed over, and returns it as the baseline of the next one.
    pub fn seal(
        self,
        root: &StateRoot,
        config: &SupervisorConfig,
        intent: &CaptureIntent,
        _reserved: &Reservation,
    ) -> Result<Baseline> {
        let Self {
            key,
            manifest,
            stage,
            saved,
            baseline,
        } = self;
        let destination = root.checkpoint(intent.id);
        let (memory, state) = memory_files(&manifest.attached)
            .split_first()
            .ok_or_else(|| Error::internal("a checkpoint has no memory"))?;
        let mut headers = BTreeMap::new();
        for (source, name) in saved.files {
            let unchanged = saved.unchanged.as_ref().filter(|_| name == *memory);
            let earlier = match &baseline {
                Some(baseline) => baseline.file(&name)?,
                None => None,
            };
            if unchanged.is_some() && earlier.is_none() {
                return Err(Error::conflict(
                    "the last checkpoint was removed while only what changed since was captured",
                ));
            }

            let header = keys::seal(
                &key,
                keys::binding(intent.id, &name)?,
                &source,
                &destination.join(&name),
                earlier.as_ref().map(|earlier| earlier.earlier(unchanged)),
            )?;
            headers.insert(name, header);
        }

        let sealed = |name: &str| inspect_sealed(&destination.join(name));
        let manifest = Manifest {
            sealed: Some(SealedFiles {
                memory: sealed(memory)?,
                used_memory_bytes: headers.get(*memory).map_or(0, SealedHeader::data_bytes),
                state: state
                    .iter()
                    .map(|name| sealed(name))
                    .collect::<Result<_, _>>()?,
                private_disk: sealed(PRIVATE_DISK)?,
                volumes: (0..volume_count(&manifest))
                    .map(|index| sealed(&volume_disk(index)))
                    .collect::<Result<_, _>>()?,
            }),
            ..manifest
        };
        capsid_host::atomic_json(&destination.join(MANIFEST), &manifest)?;
        capsid_host::sync_directory(&destination)?;
        capsid_host::sync_directory(root.checkpoints())?;
        fs::remove_dir_all(&stage)?;
        drop(saved.lent);
        handed::forget(root, config.attempt, Sealed::Checkpoint(intent.id))?;
        let baseline = Baseline::new(root, intent.id, headers);
        if config.spec.checkpoint.track_changes && intent.keep_running {
            return baseline.keep(root, config.attempt);
        }
        Ok(baseline)
    }
}

// Notes how the ended sandbox of an in-place checkpoint left its volumes. The
// host had those of a gVisor sandbox mounted, and wrote to them once more as it
// unmounted them.
pub fn settle_volumes(
    root: &StateRoot,
    config: &SupervisorConfig,
    checkpoint: CheckpointId,
) -> Result<()> {
    if !matches!(config.runtime, RuntimeConfig::Gvisor(_)) || config.spec.mounts.is_empty() {
        return Ok(());
    }

    let path = root.checkpoint(checkpoint).join(MANIFEST);
    let manifest = Manifest {
        left_volumes: left_volumes(root, config)?,
        ..capsid_host::read_json(&path)?
    };
    Ok(capsid_host::atomic_json(&path, &manifest)?)
}

// Removes what a capture left of a checkpoint. One that is still being sealed
// ends with that; sandboxes that started from it keep what they map.
pub fn discard(root: &StateRoot, checkpoint: CheckpointId) -> Result<()> {
    opened::remove(root, checkpoint)?;
    fs::remove_dir_all(root.checkpoint(checkpoint)).ignore_not_found()?;
    if root.checkpoints().try_exists()? {
        capsid_host::sync_directory(root.checkpoints())?;
    }
    Ok(())
}

// Removes what a capture wrote before it was sealed.
pub fn discard_stage(root: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    Ok(host::remove_root(&Layout::of(root, config)?.stage)?)
}

// What the checkpoint is of, as far as it is known before the sandbox stands
// still.
fn describe(
    root: &StateRoot,
    config: &SupervisorConfig,
    intent: &CaptureIntent,
) -> Result<Manifest> {
    Ok(Manifest {
        mode: config.mode,
        version: versions::CHECKPOINT,
        id: intent.id,
        project: config.project,
        instance: config.instance,
        source_attempt: config.attempt,
        spec: config.spec.clone(),
        compatibility: compatibility(&config.runtime)?,
        attached: match config.runtime {
            RuntimeConfig::Gvisor(_) => Attached::Gvisor,
            _ => firecracker::attached(root, &config.spec.image)?,
        },
        sealed: None,
        left_volumes: Vec::new(),
    })
}

// An in-place checkpoint leaves its volumes where they are. The guest's memory
// expects them as they are now, so that has to last as long as the checkpoint.
fn left_volumes(root: &StateRoot, config: &SupervisorConfig) -> Result<Vec<Modified>> {
    volumes(root, config)
        .map(|(volume, _)| {
            open_file(&volume)?.sync_all()?;
            modified(&volume)
        })
        .collect()
}

// Clones disks into `stage`. The guest stands still, and so do they.
fn clone_disks(
    stage: &Path,
    disks: impl Iterator<Item = (PathBuf, String)>,
) -> Result<Vec<(PathBuf, String)>> {
    disks
        .map(|(source, name)| {
            let clone = stage.join(&name);
            capsid_host::clone_private(&source, &clone, None)?;
            Ok((clone, name))
        })
        .collect()
}
