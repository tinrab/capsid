use std::{
    fs,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_core::{files, units::mib};
use capsid_error::{Error, Result};
use capsid_host::{StateRoot, secret::sealed_length};
use capsid_model::{
    CheckpointId, RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest},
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
        VmState,
    },
    label,
};
use capsid_transfer::{MANIFEST, inspect_artifact, modified, open_file};

use crate::{
    keys,
    ledger::{self, Reservation},
    manifest::{CaptureIntent, compatibility, validate},
    opened,
};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(120);

const RESERVE_SLACK_BYTES: u64 = 2 * 1024 * 1024;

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
    if intent.schema_version != versions::STATE_RECORD
        || intent.instance != config.instance
        || intent.source_attempt != config.attempt
    {
        return Err(Error::invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }

    let private_bytes = open_file(&root.instance(config.instance).private_disk())?
        .metadata()?
        .len();
    // The plain memory in the stage, the sealed copies, and, unless the
    // checkpoint stays in place, the clones of the disk and the volumes that
    // the opened copy keeps with the memory.
    let memory = mib(u64::from(config.spec.resources.memory_mib));
    let mut needed = memory
        .saturating_add(sealed_length(memory))
        .saturating_add(sealed_length(private_bytes))
        .saturating_add(RESERVE_SLACK_BYTES);
    if !intent.in_place {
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

// Captures the VM into the space that `reserve` promised, sealed under the
// key the worker handed over.
pub fn capture(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
    _reserved: &Reservation,
) -> Result<Manifest> {
    let disk = root.instance(config.instance).private_disk();
    let destination = root.checkpoint(intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let key = keys::handed_over(root, config.attempt, intent.id)?;
    let sources = inspect_sources(root, config)?;
    files::private_directory(&destination)?;
    let stage = create_stage(config, vm)?;
    quiesce(config, vm, intent.id)?;
    pause_and_snapshot(vm, CHECKPOINT_STAGE)?;
    // The paused guest's memory expects the volumes as they are now; they
    // must reach the disk with it.
    for index in 0..config.spec.mounts.len() {
        open_file(&vm.join(firecracker::volume_disk(index)))?.sync_all()?;
    }

    // The guest stays paused, so its disks hold still while they are cloned
    // for the opened copy. An idle checkpoint seals its private disk in place
    // and leaves its volumes where they are.
    let mut sealed = vec![
        (stage.join(SNAPSHOT_MEMORY), SNAPSHOT_MEMORY.to_owned()),
        (stage.join(SNAPSHOT_MACHINE), SNAPSHOT_MACHINE.to_owned()),
    ];
    if intent.in_place {
        sealed.push((disk, PRIVATE_DISK.to_owned()));
    } else {
        let mut disks = vec![(disk, PRIVATE_DISK.to_owned())];
        disks.extend((0..config.spec.mounts.len()).map(|index| {
            let name = firecracker::volume_disk(index);
            (vm.join(&name), name)
        }));
        for (source, name) in disks {
            let clone = stage.join(&name);
            capsid_host::clone_private(&source, &clone, None)?.sync_all()?;
            sealed.push((clone, name));
        }
    }

    // What the checkpoint keeps is staged, so a sandbox that goes on can run
    // while it is sealed.
    if intent.keep_running {
        release(config, vm, intent.id, true)?;
    }

    for (source, name) in &sealed {
        keys::seal(
            &key,
            keys::binding(intent.id, name)?,
            source,
            &destination.join(name),
        )?;
    }

    let mounted = (0..config.spec.mounts.len()).map(firecracker::volume_disk);
    let (mut volumes, mut left_volumes) = (Vec::new(), Vec::new());
    if intent.in_place {
        left_volumes = mounted
            .map(|name| modified(&vm.join(name)))
            .collect::<Result<_>>()?;
    } else {
        volumes = mounted
            .map(|name| inspect_artifact(&destination.join(name)))
            .collect::<Result<_, _>>()?;
    }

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
    // An idle checkpoint gives the sandbox's resources up, so it keeps no
    // plaintext; any other keeps it for the restores and forks that follow.
    if intent.in_place {
        for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE] {
            fs::remove_file(stage.join(name))?;
        }
    } else {
        opened::keep(root, &manifest, &stage)?;
    }

    capsid_host::sync_directory(&stage)?;
    keys::forget(root, config.attempt, intent.id)?;
    Ok(manifest)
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

fn quiesce(config: &SupervisorConfig, vm: &Path, checkpoint: CheckpointId) -> Result<()> {
    confirm_quiesced(config, &prepare(config, vm, checkpoint)?, checkpoint)
}

// Asks the guest to stop its applications at a barrier for `checkpoint`.
pub fn prepare(config: &SupervisorConfig, vm: &Path, checkpoint: CheckpointId) -> Result<Status> {
    guest(
        config,
        &Channel::in_directory(vm),
        Action::Prepare { checkpoint },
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
pub fn pause_and_snapshot(vm: &Path, stage: &str) -> Result<()> {
    let path = |name| firecracker::guest_path(&format!("{stage}/{name}"));
    let api = vm.join(API_SOCKET);
    firecracker::set_state(&api, VmState::Paused)?;
    firecracker::create_snapshot(&api, &path(SNAPSHOT_MACHINE), &path(SNAPSHOT_MEMORY))?;
    Ok(())
}

// Resumes a VM that a capture paused and releases the guest's barrier.
pub fn release(
    config: &SupervisorConfig,
    vm: &Path,
    checkpoint: CheckpointId,
    captured: bool,
) -> Result<()> {
    let api = vm.join(API_SOCKET);
    if firecracker::state(&api)? == Some(VmState::Paused) {
        firecracker::set_state(&api, VmState::Resumed)?;
    }

    let status = guest(
        config,
        &Channel::in_directory(vm),
        Action::Cancel {
            checkpoint,
            captured,
        },
    )?;
    if status.phase != Phase::Running {
        return Err(Error::invalid(
            "guest did not confirm the release of its checkpoint barrier",
        ));
    }
    Ok(())
}

pub fn guest(config: &SupervisorConfig, channel: &Channel, action: Action) -> Result<Status> {
    match channel.request_timeout(
        config.attempt,
        label::CHECKPOINT_BARRIER,
        GuestAction::Checkpoint {
            version: capsid_protocol::VERSION,
            action,
        },
        TIMEOUT,
    )? {
        GuestResult::Checkpoint { status }
            if status.version == capsid_protocol::VERSION && status.attempt == config.attempt =>
        {
            Ok(status)
        }
        GuestResult::Error { category, message } => Err(Error::failure(category, message)),
        _ => Err(Error::invalid("unexpected checkpoint barrier response")),
    }
}

pub fn cancel_capture(config: &SupervisorConfig, vm: &Path, intent: &CaptureIntent) -> Result<()> {
    // No guest barrier or VMM mutation can precede this directory.
    if !vm.join(CHECKPOINT_STAGE).try_exists()? {
        return Ok(());
    }

    release(config, vm, intent.id, false)
}
