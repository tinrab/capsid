use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    time::Duration,
};

use capsid_artifact::image::PreparedImage;
use capsid_attempt::SupervisorConfig;
use capsid_core::{files, units::mib};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    CheckpointId, RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest},
    versions,
};
use capsid_protocol::{
    GuestAction, GuestResult, Hasher,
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
use capsid_transfer::{MANIFEST, inspect_artifact, open_file};
use rustix::{
    fs::fchown,
    process::{getegid, geteuid},
};

use crate::{
    manifest::{CaptureIntent, compatibility, validate},
    quota,
};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(120);

const RESERVE_SLACK_BYTES: u64 = 2 * 1024 * 1024;

struct Sources {
    compatibility: Compatibility,
    kernel: Artifact,
    runtime: Artifact,
    application: Artifact,
}

pub fn capture(
    root: &StateRoot,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> Result<Manifest> {
    validate(config, intent.in_place)?;
    if intent.schema_version != versions::STATE_RECORD
        || intent.instance != config.instance
        || intent.source_attempt != config.attempt
    {
        return Err(Error::invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }

    let disk = root.instance(config.instance).private_disk();
    let private_bytes = open_file(&disk)?.metadata()?.len();
    // Captures on one host take turns, so that two cannot both reserve the
    // same free space.
    let _capturing = capsid_host::lock_file(&root.checkpoint_lock())?;
    reserve(root, config, private_bytes)?;
    let destination = root.checkpoint(intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let sources = inspect_sources(root, config)?;
    files::private_directory(&destination)?;
    let stage = create_stage(config, vm)?;
    quiesce(config, vm, intent.id)?;
    snapshot_machine(config, vm, &stage, &destination)?;
    // The paused guest's memory expects the volumes as they are now; they
    // must reach the disk with it.
    for index in 0..config.spec.mounts.len() {
        open_file(&vm.join(firecracker::volume_disk(index)))?.sync_all()?;
    }

    let private_disk = copy_private_disk(&disk, &destination.join(PRIVATE_DISK), private_bytes)?;
    let manifest = Manifest {
        mode: config.mode,
        version: versions::STATE_RECORD,
        id: intent.id,
        instance: config.instance,
        source_attempt: config.attempt,
        spec: config.spec.clone(),
        compatibility: sources.compatibility,
        memory: inspect_artifact(&destination.join(SNAPSHOT_MEMORY))?,
        machine_state: inspect_artifact(&destination.join(SNAPSHOT_MACHINE))?,
        private_disk,
        kernel: sources.kernel,
        runtime: sources.runtime,
        application: sources.application,
    };
    capsid_host::atomic_json(&destination.join(MANIFEST), &manifest)?;
    capsid_host::sync_directory(&destination)?;
    capsid_host::sync_directory(root.checkpoints())?;
    Ok(manifest)
}

fn reserve(root: &StateRoot, config: &SupervisorConfig, private_bytes: u64) -> Result<()> {
    let memory_bytes = mib(u64::from(config.spec.resources.memory_mib));
    // Include snapshot staging, publication, and a later writable restore copy.
    let reserved = memory_bytes
        .saturating_mul(2)
        .saturating_add(private_bytes.saturating_mul(2))
        .saturating_add(RESERVE_SLACK_BYTES);
    quota::reserve(root, reserved)
}

fn inspect_sources(root: &StateRoot, config: &SupervisorConfig) -> Result<Sources> {
    let image = PreparedImage::open(root, &config.spec.image)?;
    Ok(Sources {
        compatibility: compatibility(&config.runtime.firecracker()?.firecracker)?,
        kernel: inspect_artifact(&image.kernel.path)?,
        runtime: inspect_artifact(&image.runtime.path)?,
        application: inspect_artifact(&image.application.path)?,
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
    guest(config, vm, Action::Prepare { checkpoint })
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
pub fn pause_and_snapshot(config: &SupervisorConfig, vm: &Path, stage: &str) -> Result<()> {
    let path = |name| firecracker::guest_path(config.mode, &format!("{stage}/{name}"));
    let api = vm.join(API_SOCKET);
    firecracker::set_state(&api, VmState::Paused)?;
    firecracker::create_snapshot(&api, &path(SNAPSHOT_MACHINE), &path(SNAPSHOT_MEMORY))?;
    Ok(())
}

// Resumes a VM that a capture paused and releases the guest's barrier.
pub fn release(config: &SupervisorConfig, vm: &Path, checkpoint: CheckpointId) -> Result<()> {
    let api = vm.join(API_SOCKET);
    if firecracker::state(&api)? == Some(VmState::Paused) {
        firecracker::set_state(&api, VmState::Resumed)?;
    }

    let status = guest(config, vm, Action::Cancel { checkpoint })?;
    if status.phase != Phase::Running {
        return Err(Error::invalid(
            "guest did not confirm the release of its checkpoint barrier",
        ));
    }
    Ok(())
}

fn snapshot_machine(
    config: &SupervisorConfig,
    vm: &Path,
    stage: &Path,
    destination: &Path,
) -> Result<()> {
    pause_and_snapshot(config, vm, CHECKPOINT_STAGE)?;
    for name in [SNAPSHOT_MEMORY, SNAPSHOT_MACHINE] {
        let file = open_file(&stage.join(name))?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        if config.mode == RuntimeMode::Jailed {
            fchown(&file, Some(geteuid()), Some(getegid()))?;
        }

        file.sync_all()?;
        fs::rename(stage.join(name), destination.join(name))?;
    }
    Ok(())
}

// Copies the private disk and hashes it on the way, so the manifest describes
// the bytes that were written.
fn copy_private_disk(source: &Path, destination: &Path, private_bytes: u64) -> Result<Artifact> {
    let mut source = open_file(source)?;
    let mut output = capsid_host::create_private(destination)?;
    let mut hasher = Hasher::default();
    capsid_host::copy_exact(
        &mut source,
        &mut output,
        private_bytes,
        TIMEOUT,
        "private disk",
        |chunk| hasher.update(chunk),
    )?;
    output.sync_all()?;
    Ok(Artifact {
        size_bytes: private_bytes,
        digest: hasher.digest(),
    })
}

pub fn guest(config: &SupervisorConfig, vm: &Path, action: Action) -> Result<Status> {
    match Channel::in_directory(vm).request_timeout(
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

    release(config, vm, intent.id)
}
