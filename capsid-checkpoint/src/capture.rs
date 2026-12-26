use std::{
    collections::BTreeMap,
    fs, iter,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::{
    SupervisorConfig,
    keys::{self as handed, Sealed},
};
use capsid_core::{
    ErrorReport, IgnoreNotFound, diagnostic, files, procfs,
    units::{GIB, MIB, mib},
};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{Block, SealedHeader, SealingKey, sealed_length},
};
use capsid_model::{
    CheckpointId, ProcessIdentity, RuntimeMode,
    checkpoint::{Artifact, Manifest, Modified, Purpose, SealedFiles},
    versions,
};
use capsid_protocol::{
    GuestAction, GuestResult,
    checkpoint::{Action, Phase, Status},
};
use capsid_runtime::{
    Channel,
    firecracker::{
        self, API_SOCKET, CHECKPOINT_STAGE, LentMemory, PRIVATE_DISK, SNAPSHOT_MACHINE,
        SNAPSHOT_MEMORY, SnapshotType,
    },
    label, was_cut,
};
use capsid_transfer::{MANIFEST, inspect_sealed, modified, open_file};

use crate::{
    baseline::Baseline,
    changes,
    gate::Gate,
    keys,
    ledger::{self, Reservation},
    manifest::{CaptureIntent, compatibility, validate, volume_count},
    opened, reclaim,
};

const BARRIER_TIMEOUT: Duration = Duration::from_mins(2);

// How soon a guest that cut a request is asked again.
const CUT_INTERVAL: Duration = Duration::from_millis(50);

const RESERVE_SLACK_BYTES: u64 = 2 * MIB;

// How often the guest's memory has to fit into what the host has available
// before a snapshot takes as much once more.
const SPARE_FACTOR: u64 = 2;

// The most that a save copies while its sandbox stands still, where files can't
// share blocks.
const MAX_COPIED_BYTES: u64 = GIB;

// Checks that this supervisor may capture its VM and promises the space for it,
// while the VM still runs.
pub fn reserve(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> Result<Reservation> {
    validate(config)?;
    if intent.instance != config.instance || intent.source_attempt != config.attempt {
        return Err(Error::invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }

    let private = root.instance(config.instance).private_disk();
    if intent.purpose == Purpose::Save {
        check_copied(config, vm, &private)?;
    }

    let private_bytes = open_file(&private)?.metadata()?.len();
    // The plain memory, the sealed copies, and, unless the checkpoint stays in
    // place, the clones of the disk and the volumes.
    let memory = mib(u64::from(config.spec.resources.memory_mib));
    let mut needed = memory
        .saturating_add(sealed_length(memory))
        .saturating_add(sealed_length(private_bytes))
        .saturating_add(RESERVE_SLACK_BYTES);
    if !intent.purpose.in_place() {
        needed = needed.saturating_add(private_bytes);
        for index in 0..config.spec.mounts.len() {
            let volume = open_file(&vm.join(firecracker::volume_disk(index)))?
                .metadata()?
                .len();
            needed = needed
                .saturating_add(volume)
                .saturating_add(sealed_length(volume));
        }
    }
    ledger::reserve(
        root,
        config.project,
        needed,
        vec![
            root.checkpoint(intent.id).into(),
            vm.join(CHECKPOINT_STAGE),
            opened::directory(root, intent.id),
        ],
    )
}

// Refuses a save that would keep its sandbox from running for long, every time.
fn check_copied(config: &SupervisorConfig, vm: &Path, private: &Path) -> Result<()> {
    let mut copied = capsid_host::cloned_bytes(private, vm)?;
    for index in 0..config.spec.mounts.len() {
        let volume = vm.join(firecracker::volume_disk(index));
        copied = copied.saturating_add(capsid_host::cloned_bytes(&volume, vm)?);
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

// What a capture took from the VM, which needs that no longer to finish.
pub struct Staged {
    key: SealingKey,

    // It names no sealed files yet.
    manifest: Manifest,

    // What the capture wrote to in the VM directory.
    stage: PathBuf,

    lent: Option<LentMemory>,

    // The files to seal, with their names in the checkpoint.
    files: Vec<(PathBuf, String)>,

    // The sandbox's last checkpoint, if this host knows it.
    baseline: Option<Baseline>,

    // What the memory file holds for pages that are as they were in `baseline`,
    // if it has only the others.
    unchanged: Option<Block>,
}

// Captures the VM into the space that `reserve` promised. One that keeps running
// does so from here on, and forks of a kept checkpoint can start.
//
// `baseline` is what the VM was last captured into or restored from. It serves
// one capture, successful or not: the VMM then counts changes from a new one.
pub fn stage(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    vmm: ProcessIdentity,
    intent: &CaptureIntent,
    baseline: Option<Baseline>,
    gate: &Gate,
) -> Result<Staged> {
    let disk = root.instance(config.instance).private_disk();
    let destination = root.checkpoint(intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let key = handed::handed_over(root, config.attempt, Sealed::Checkpoint(intent.id))?;
    let mut manifest = describe(root, config, intent)?;
    files::private_directory(&destination)?;
    let stage = create_stage(config, vm)?;
    let lent = lend(root, config, vmm);
    let snapshot = lent
        .as_ref()
        .map_or_else(|| stage.clone(), LentMemory::path);
    let drop_cache = intent
        .page_cache
        .unwrap_or(config.spec.checkpoint.page_cache)
        .dropped(intent.keep_running);
    // The VMM doesn't count memory that the guest gave back as changed, and
    // restores of a kept checkpoint need all of it at once.
    let changes = config.spec.checkpoint.track_changes
        && intent.purpose == Purpose::Save
        && !drop_cache
        && lent.is_some()
        && match &baseline {
            Some(baseline) => baseline.file(SNAPSHOT_MEMORY)?.is_some(),
            None => false,
        };
    let unchanged = changes
        .then(|| changes::mark(&snapshot.join(SNAPSHOT_MEMORY)))
        .transpose()?;
    let status = prepare(config, vm, intent, drop_cache, gate)?;
    confirm_quiesced(config, &status, intent.id)?;
    if let Some(free_mib) = status.free_mib {
        reclaim::take_free(vm, free_mib);
    }

    let snapshot_type = if changes {
        SnapshotType::Diff
    } else {
        SnapshotType::Full
    };
    pause_and_snapshot(vm, CHECKPOINT_STAGE, snapshot_type, gate)?;
    let mut files = vec![
        (snapshot.join(SNAPSHOT_MEMORY), SNAPSHOT_MEMORY.to_owned()),
        (snapshot.join(SNAPSHOT_MACHINE), SNAPSHOT_MACHINE.to_owned()),
    ];
    let mounted = (0..config.spec.mounts.len()).map(firecracker::volume_disk);
    if intent.purpose.in_place() {
        files.push((disk, PRIVATE_DISK.to_owned()));
        manifest.left_volumes = leave_volumes(vm, mounted)?;
    } else {
        let volumes = mounted.map(|name| (vm.join(&name), name));
        let disks = iter::once((disk, PRIVATE_DISK.to_owned())).chain(volumes);
        files.extend(clone_disks(&stage, disks)?);
    }

    // What the checkpoint keeps is staged, so a sandbox that goes on can run
    // while it is sealed.
    if intent.keep_running {
        release(config, vm, intent.id, true, gate)?;
    }

    // Only restores and forks of a kept checkpoint follow soon, so no other
    // keeps its plaintext.
    if intent.purpose == Purpose::Kept {
        let opened = opened::keep(root, &manifest, &files)?;
        for (file, name) in &mut files {
            *file = opened.join(name);
        }
    }
    Ok(Staged {
        key,
        manifest,
        stage,
        lent,
        files,
        baseline,
        unchanged,
    })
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
            lent,
            files,
            baseline,
            unchanged,
        } = self;
        let destination = root.checkpoint(intent.id);
        let mut headers = BTreeMap::new();
        for (source, name) in files {
            let unchanged = unchanged.as_ref().filter(|_| name == SNAPSHOT_MEMORY);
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
                memory: sealed(SNAPSHOT_MEMORY)?,
                used_memory_bytes: headers
                    .get(SNAPSHOT_MEMORY)
                    .map_or(0, SealedHeader::data_bytes),
                machine_state: sealed(SNAPSHOT_MACHINE)?,
                private_disk: sealed(PRIVATE_DISK)?,
                volumes: (0..volume_count(&manifest))
                    .map(|index| sealed(&firecracker::volume_disk(index)))
                    .collect::<Result<_, _>>()?,
            }),
            ..manifest
        };
        capsid_host::atomic_json(&destination.join(MANIFEST), &manifest)?;
        capsid_host::sync_directory(&destination)?;
        capsid_host::sync_directory(root.checkpoints())?;
        fs::remove_dir_all(&stage)?;
        drop(lent);
        handed::forget(root, config.attempt, Sealed::Checkpoint(intent.id))?;
        let baseline = Baseline::new(root, intent.id, headers);
        if config.spec.checkpoint.track_changes && intent.keep_running {
            return baseline.keep(root, config.attempt);
        }
        Ok(baseline)
    }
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

// What the checkpoint is of, as far as it is known before its files are.
fn describe(
    root: &StateRoot,
    config: &SupervisorConfig,
    intent: &CaptureIntent,
) -> Result<Manifest> {
    // Opening the prepared image verifies its files.
    let image = PreparedImage::open(root, &config.spec.image)?;
    let artifact = |file: &capsid_runtime::Artifact| Artifact {
        size_bytes: file.size_bytes,
        digest: file.digest.clone(),
    };
    Ok(Manifest {
        mode: config.mode,
        version: versions::CHECKPOINT,
        id: intent.id,
        project: config.project,
        instance: config.instance,
        source_attempt: config.attempt,
        spec: config.spec.clone(),
        compatibility: compatibility(&config.runtime.firecracker()?.firecracker)?,
        kernel: artifact(&image.kernel),
        runtime: artifact(&image.runtime),
        application: artifact(&image.application),
        sealed: None,
        left_volumes: Vec::new(),
    })
}

fn create_stage(config: &SupervisorConfig, vm: &Path) -> Result<PathBuf> {
    let stage = vm.join(CHECKPOINT_STAGE);
    if stage.try_exists()? {
        return Err(Error::conflict(
            "another capture owns the VM snapshot staging directory",
        ));
    }

    files::private_directory(&stage)?;
    if config.mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&stage)?;
    }
    Ok(stage)
}

// An in-place checkpoint leaves its volumes where they are. The guest's memory
// expects them as they are now, so that has to last as long as the checkpoint.
fn leave_volumes(vm: &Path, names: impl Iterator<Item = String>) -> Result<Vec<Modified>> {
    names
        .map(|name| {
            let volume = vm.join(name);
            open_file(&volume)?.sync_all()?;
            modified(&volume)
        })
        .collect()
}

// Clones disks into `stage`. The guest stays paused, so they hold still.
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

// Memory of the host for the snapshot, which would keep the guest paused for
// longer on the disk, if the host has enough to spare.
fn lend(root: &StateRoot, config: &SupervisorConfig, vmm: ProcessIdentity) -> Option<LentMemory> {
    let memory_mib = u64::from(config.spec.resources.memory_mib);
    let available = procfs::meminfo().ok()?.available_mib;
    if available < memory_mib.saturating_mul(SPARE_FACTOR) {
        return None;
    }

    LentMemory::create(root, config.mode, config.attempt, vmm, mib(memory_mib))
        .inspect_err(|error| {
            diagnostic::warning!(
                "the snapshot of {} goes to the disk instead of the host's memory: {}",
                config.instance,
                error.report()
            );
        })
        .ok()
}

// Asks the guest to stop its applications at the capture's barrier.
fn prepare(
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
    drop_cache: bool,
    gate: &Gate,
) -> Result<Status> {
    guest(
        config,
        &Channel::in_directory(vm),
        Action::Prepare {
            checkpoint: intent.id,
            announced: intent.purpose != Purpose::Save,
            flush: intent.purpose.in_place(),
            drop_cache,
        },
        gate,
    )
}

pub fn confirm_quiesced(
    config: &SupervisorConfig,
    status: &Status,
    checkpoint: CheckpointId,
) -> Result<()> {
    if status.phase != Phase::Quiesced
        || status.checkpoint != checkpoint
        || status.source_attempt != config.attempt
    {
        return Err(Error::invalid(
            "guest did not confirm this checkpoint barrier",
        ));
    }
    Ok(())
}

// Pauses the VM and writes its memory and machine state into the directory
// `stage` of the VM root.
pub fn pause_and_snapshot(
    vm: &Path,
    stage: &str,
    snapshot_type: SnapshotType,
    gate: &Gate,
) -> Result<()> {
    let path = |name| firecracker::guest_path(&format!("{stage}/{name}"));
    gate.hold()?;
    firecracker::create_snapshot(
        &vm.join(API_SOCKET),
        snapshot_type,
        &path(SNAPSHOT_MACHINE),
        &path(SNAPSHOT_MEMORY),
    )?;
    Ok(())
}

// Resumes a VM that a capture paused and releases the guest's barrier.
pub fn release(
    config: &SupervisorConfig,
    vm: &Path,
    checkpoint: CheckpointId,
    captured: bool,
    gate: &Gate,
) -> Result<()> {
    gate.release()?;
    reclaim::give_back(vm)?;
    let cancel = Action::Cancel {
        checkpoint,
        captured,
    };
    end_barrier(config, &Channel::in_directory(vm), &cancel, gate)
}

// Asks the guest to let its applications run on. Its VM may just run on from a
// snapshot and cut this connection too, so a request that is cut is made again.
pub(crate) fn end_barrier(
    config: &SupervisorConfig,
    channel: &Channel,
    action: &Action,
    gate: &Gate,
) -> Result<()> {
    let ended = capsid_core::poll_until(BARRIER_TIMEOUT, CUT_INTERVAL, || {
        match guest(config, channel, action.clone(), gate) {
            Err(Error::Io(error)) if was_cut(&error) => Ok(None),
            answered => answered.map(Some),
        }
    })?;
    if ended.is_none_or(|status| status.phase != Phase::Running) {
        return Err(Error::invalid(
            "guest did not confirm the release of its checkpoint barrier",
        ));
    }
    Ok(())
}

// Asks the guest for a step of its barrier. One that has no lease answers once
// it has one again, and takes the same step twice for one.
pub fn guest(
    config: &SupervisorConfig,
    channel: &Channel,
    action: Action,
    gate: &Gate,
) -> Result<Status> {
    loop {
        let followed = gate.wait();
        match ask(config, channel, action.clone()) {
            Err(_) if followed && gate.lapsed() => {}
            answered => return answered,
        }
    }
}

// Asks the guest until it answers with what `accepted` waits for; `refusal`
// then carries what went wrong last.
pub fn await_guest(
    timeout: Duration,
    interval: Duration,
    mut ask: impl FnMut() -> Result<Status>,
    accepted: impl Fn(&Status) -> bool,
    refusal: Error,
) -> Result<()> {
    let mut last = None;
    let answered = capsid_core::poll_until(timeout, interval, || {
        let answer = ask();
        let reached = answer.as_ref().is_ok_and(&accepted);
        last = answer.err();
        Ok::<_, Error>(reached.then_some(()))
    })?;
    match (answered, last) {
        (Some(()), _) => Ok(()),
        (None, Some(error)) => Err(refusal.with_source(error)),
        (None, None) => Err(refusal),
    }
}

fn ask(config: &SupervisorConfig, channel: &Channel, action: Action) -> Result<Status> {
    match channel.request_timeout(
        config.attempt,
        label::CHECKPOINT_BARRIER,
        GuestAction::Checkpoint {
            version: capsid_protocol::VERSION,
            action,
        },
        BARRIER_TIMEOUT,
    )? {
        GuestResult::Checkpoint { status }
            if status.version == capsid_protocol::VERSION && status.attempt == config.attempt =>
        {
            Ok(status)
        }
        _ => Err(Error::unexpected_reply("the guest agent")),
    }
}

pub fn cancel_capture(
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
    gate: &Gate,
) -> Result<()> {
    // No guest barrier or VMM mutation can precede this directory.
    if !vm.join(CHECKPOINT_STAGE).try_exists()? {
        return Ok(());
    }

    release(config, vm, intent.id, false, gate)
}
