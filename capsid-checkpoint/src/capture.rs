use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::{
    SupervisorConfig,
    keys::{self as handed, Sealed},
};
use capsid_core::{
    files,
    units::{GIB, MIB, mib},
};
use capsid_error::{Error, Result};
use capsid_host::{
    StateRoot,
    secret::{SealingKey, sealed_length},
};
use capsid_model::{
    CheckpointId, RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest, Modified, Purpose},
    versions,
};
use capsid_protocol::{
    GuestAction, GuestResult,
    checkpoint::{Action, Phase, Status},
};
use capsid_runtime::{
    Channel,
    firecracker::{
        self, API_SOCKET, CHECKPOINT_STAGE, PRIVATE_DISK, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY,
    },
    label,
};
use capsid_transfer::{MANIFEST, inspect_artifact, modified, open_file};

use crate::{
    gate::Gate,
    keys,
    ledger::{self, Reservation},
    manifest::{CaptureIntent, compatibility, validate},
    opened,
};

const BARRIER_TIMEOUT: Duration = Duration::from_mins(2);

const RESERVE_SLACK_BYTES: u64 = 2 * MIB;

// The most that a save copies while its sandbox stands still, where files can't
// share blocks.
const MAX_COPIED_BYTES: u64 = GIB;

struct Sources {
    compatibility: Compatibility,

    kernel: Artifact,

    runtime: Artifact,

    application: Artifact,
}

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
    // The plain memory in the stage, the sealed copies, and, unless the
    // checkpoint stays in place, the clones of the disk and the volumes.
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

    sources: Sources,

    stage: PathBuf,

    // The files to seal, with their names in the checkpoint.
    files: Vec<(PathBuf, String)>,

    left_volumes: Vec<Modified>,
}

// Captures the VM into the space that `reserve` promised. One that keeps running
// does so from here on.
pub fn stage(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
    gate: &Gate,
) -> Result<Staged> {
    let disk = root.instance(config.instance).private_disk();
    let destination = root.checkpoint(intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let key = handed::handed_over(root, config.attempt, Sealed::Checkpoint(intent.id))?;
    let sources = inspect_sources(root, config)?;
    files::private_directory(&destination)?;
    let stage = create_stage(config, vm)?;
    let announced = intent.purpose != Purpose::Save;
    let status = prepare(config, vm, intent.id, announced, gate)?;
    confirm_quiesced(config, &status, intent.id)?;
    pause_and_snapshot(vm, CHECKPOINT_STAGE, gate)?;
    let mounted: Vec<_> = (0..config.spec.mounts.len())
        .map(firecracker::volume_disk)
        .collect();
    // The paused guest's memory expects the volumes as they are now; they
    // must reach the disk with it.
    for name in &mounted {
        open_file(&vm.join(name))?.sync_all()?;
    }

    // The guest stays paused, so its disks hold still while they are cloned.
    // An in-place checkpoint seals its private disk where it is and leaves its
    // volumes there.
    let mut files = vec![
        (stage.join(SNAPSHOT_MEMORY), SNAPSHOT_MEMORY.to_owned()),
        (stage.join(SNAPSHOT_MACHINE), SNAPSHOT_MACHINE.to_owned()),
    ];
    let mut left_volumes = Vec::new();
    if intent.purpose.in_place() {
        files.push((disk, PRIVATE_DISK.to_owned()));
        for name in &mounted {
            left_volumes.push(modified(&vm.join(name))?);
        }
    } else {
        let mut disks = vec![(disk, PRIVATE_DISK.to_owned())];
        disks.extend(mounted.into_iter().map(|name| (vm.join(&name), name)));
        for (source, name) in disks {
            let clone = stage.join(&name);
            capsid_host::clone_private(&source, &clone, None)?.sync_all()?;
            files.push((clone, name));
        }
    }

    // What the checkpoint keeps is staged, so a sandbox that goes on can run
    // while it is sealed.
    if intent.keep_running {
        release(config, vm, intent.id, true, gate)?;
    }
    Ok(Staged {
        key,
        sources,
        stage,
        files,
        left_volumes,
    })
}

impl Staged {
    // Makes the checkpoint of what was captured, sealed under the key the worker
    // handed over.
    pub fn seal(
        self,
        root: &StateRoot,
        config: &SupervisorConfig,
        intent: &CaptureIntent,
        _reserved: &Reservation,
    ) -> Result<()> {
        let Self {
            key,
            sources,
            stage,
            files,
            left_volumes,
        } = self;
        let destination = root.checkpoint(intent.id);
        for (source, name) in &files {
            keys::seal(
                &key,
                keys::binding(intent.id, name)?,
                source,
                &destination.join(name),
            )?;
        }

        let volumes = if intent.purpose.in_place() {
            Vec::new()
        } else {
            (0..config.spec.mounts.len())
                .map(|index| inspect_artifact(&destination.join(firecracker::volume_disk(index))))
                .collect::<Result<_, _>>()?
        };
        let manifest = Manifest {
            mode: config.mode,
            version: versions::CHECKPOINT,
            id: intent.id,
            project: config.project,
            instance: config.instance,
            source_attempt: config.attempt,
            spec: config.spec.clone(),
            compatibility: sources.compatibility,
            memory: inspect_artifact(&destination.join(SNAPSHOT_MEMORY))?,
            machine_state: inspect_artifact(&destination.join(SNAPSHOT_MACHINE))?,
            private_disk: inspect_artifact(&destination.join(PRIVATE_DISK))?,
            kernel: sources.kernel,
            runtime: sources.runtime,
            application: sources.application,
            volumes,
            left_volumes,
        };
        capsid_host::atomic_json(&destination.join(MANIFEST), &manifest)?;
        capsid_host::sync_directory(&destination)?;
        capsid_host::sync_directory(root.checkpoints())?;
        // Only restores and forks of a kept checkpoint follow soon, so no other
        // keeps its plaintext.
        if intent.purpose == Purpose::Kept {
            opened::keep(root, &manifest, &stage)?;
        } else {
            for (file, _) in files.iter().filter(|(file, _)| file.starts_with(&stage)) {
                fs::remove_file(file)?;
            }
        }

        capsid_host::sync_directory(&stage)?;
        handed::forget(root, config.attempt, Sealed::Checkpoint(intent.id))
    }
}

fn inspect_sources(root: &StateRoot, config: &SupervisorConfig) -> Result<Sources> {
    // Opening the prepared image verifies its files.
    let image = PreparedImage::open(root, &config.spec.image)?;
    let artifact = |file: &capsid_runtime::Artifact| Artifact {
        size_bytes: file.size_bytes,
        digest: file.digest.clone(),
    };
    Ok(Sources {
        compatibility: compatibility(&config.runtime.firecracker()?.firecracker)?,
        kernel: artifact(&image.kernel),
        runtime: artifact(&image.runtime),
        application: artifact(&image.application),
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

// Asks the guest to stop its applications at a barrier for `checkpoint`, and to
// tell them first if it is `announced`.
pub fn prepare(
    config: &SupervisorConfig,
    vm: &Path,
    checkpoint: CheckpointId,
    announced: bool,
    gate: &Gate,
) -> Result<Status> {
    guest(
        config,
        &Channel::in_directory(vm),
        Action::Prepare {
            checkpoint,
            announced,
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
pub fn pause_and_snapshot(vm: &Path, stage: &str, gate: &Gate) -> Result<()> {
    let path = |name| firecracker::guest_path(&format!("{stage}/{name}"));
    gate.hold()?;
    firecracker::create_snapshot(
        &vm.join(API_SOCKET),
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
    let status = guest(
        config,
        &Channel::in_directory(vm),
        Action::Cancel {
            checkpoint,
            captured,
        },
        gate,
    )?;
    if status.phase != Phase::Running {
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
        _ => Err(Error::invalid("unexpected checkpoint barrier response")),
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
