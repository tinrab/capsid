use std::{
    fs::{self, OpenOptions},
    io::{Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    time::Instant,
};

use capsid_model::{
    RuntimeMode,
    checkpoint::{Artifact, Compatibility, Manifest},
    versions,
};
use capsid_protocol::{
    CheckpointId, GuestAction, GuestResult,
    checkpoint::{Action, Phase},
};
use capsid_vmm::{
    Channel,
    firecracker::{self, VmState},
    label,
};

use super::{
    CaptureIntent, TIMEOUT, compatibility, directory, inspect_artifact, open_file, quota, validate,
};
use capsid_error::{Error, Result};
use crate::image::PreparedImage;
use capsid_attempt::SupervisorConfig;

const RESERVE_SLACK_BYTES: u64 = 2 * 1024 * 1024;
const COPY_BUFFER_BYTES: usize = 1024 * 1024;

struct Sources {
    compatibility: Compatibility,
    kernel: Artifact,
    runtime: Artifact,
    application: Artifact,
}

pub(crate) fn capture(
    root: &Path,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> Result<Manifest> {
    validate(config)?;
    if intent.version != versions::STATE_RECORD
        || intent.instance != config.instance
        || intent.source_attempt != config.attempt
    {
        return Err(Error::invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }

    let disk = root
        .join("instances")
        .join(config.instance.to_string())
        .join("private.ext4");
    let private_bytes = open_file(&disk)?.metadata()?.len();
    let checkpoints = root.join("checkpoints");
    reserve(root, config, &checkpoints, private_bytes)?;
    let destination = directory(root, intent.id);
    if destination.try_exists()? {
        return Err(Error::conflict("checkpoint capture storage already exists"));
    }

    let sources = inspect_sources(root, config)?;
    capsid_host::private_directory(&destination)?;
    let stage = create_stage(config, vm)?;
    quiesce(config, vm, intent)?;
    snapshot_machine(config, vm, &stage, &destination)?;
    copy_private_disk(&disk, &destination.join("private.ext4"), private_bytes)?;
    let manifest = Manifest {
        mode: config.mode,
        version: versions::STATE_RECORD,
        id: intent.id,
        instance: config.instance,
        source_attempt: config.attempt,
        spec: config.spec.clone(),
        compatibility: sources.compatibility,
        memory: inspect_artifact(&destination.join("memory"))?,
        machine_state: inspect_artifact(&destination.join("machine"))?,
        private_disk: inspect_artifact(&destination.join("private.ext4"))?,
        kernel: sources.kernel,
        runtime: sources.runtime,
        application: sources.application,
    };
    capsid_host::atomic_json(&destination.join("manifest.json"), &manifest)?;
    capsid_host::sync_directory(&destination)?;
    capsid_host::sync_directory(&checkpoints)?;
    Ok(manifest)
}

fn reserve(
    root: &Path,
    config: &SupervisorConfig,
    checkpoints: &Path,
    private_bytes: u64,
) -> Result<()> {
    let memory_bytes = u64::from(config.spec.resources.memory_mib) * 1024 * 1024;
    // Include snapshot staging, publication, and a later writable restore copy.
    let reserved = memory_bytes
        .saturating_mul(2)
        .saturating_add(private_bytes.saturating_mul(2))
        .saturating_add(RESERVE_SLACK_BYTES);
    capsid_host::private_directory(checkpoints)?;
    quota::reserve(root, reserved)
}

fn inspect_sources(root: &Path, config: &SupervisorConfig) -> Result<Sources> {
    let image = PreparedImage::open(root, &config.spec.image)?;
    Ok(Sources {
        compatibility: compatibility(&config.runtime.firecracker()?.firecracker)?,
        kernel: inspect_artifact(&image.kernel.path)?,
        runtime: inspect_artifact(&image.runtime.path)?,
        application: inspect_artifact(&image.application.path)?,
    })
}

fn create_stage(config: &SupervisorConfig, vm: &Path) -> Result<PathBuf> {
    let stage = vm.join("checkpoint-stage");
    if stage.try_exists()? {
        return Err(Error::conflict(
            "another capture owns the VM snapshot staging directory",
        ));
    }

    capsid_host::private_directory(&stage)?;
    if config.mode == RuntimeMode::Jailed {
        capsid_host::chown_nobody(&stage)?;
    }
    Ok(stage)
}

fn quiesce(config: &SupervisorConfig, vm: &Path, intent: &CaptureIntent) -> Result<()> {
    let checkpoint = CheckpointId::from_uuid(intent.id);
    let status = guest(config, vm, Action::Prepare { checkpoint })?;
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

fn snapshot_machine(
    config: &SupervisorConfig,
    vm: &Path,
    stage: &Path,
    destination: &Path,
) -> Result<()> {
    let vm_path = |name| {
        if config.mode == RuntimeMode::Jailed {
            format!("/checkpoint-stage/{name}")
        } else {
            format!("checkpoint-stage/{name}")
        }
    };
    let api = vm.join("api.sock");
    firecracker::set_state(&api, VmState::Paused)?;
    firecracker::create_snapshot(&api, &vm_path("machine"), &vm_path("memory"))?;
    for name in ["memory", "machine"] {
        let file = open_file(&stage.join(name))?;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::fchown(
                &file,
                Some(rustix::process::geteuid()),
                Some(rustix::process::getegid()),
            )?;
        }

        file.sync_all()?;
        fs::rename(stage.join(name), destination.join(name))?;
    }
    Ok(())
}

fn copy_private_disk(source: &Path, destination: &Path, private_bytes: u64) -> Result<()> {
    let source = open_file(source)?;
    let mut destination = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination)?;
    let deadline = Instant::now() + TIMEOUT;
    let mut source = source.take(private_bytes + 1);
    let mut buffer = vec![0; COPY_BUFFER_BYTES];
    let mut copied = 0;
    loop {
        if Instant::now() >= deadline {
            return Err(Error::timed_out("checkpoint disk copy deadline expired"));
        }

        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }

        copied += count as u64;
        if copied > private_bytes {
            return Err(Error::invalid("private disk grew during capture"));
        }

        destination.write_all(&buffer[..count])?;
    }

    if copied != private_bytes {
        return Err(Error::invalid("private disk changed during capture"));
    }

    destination.sync_all()?;
    Ok(())
}

pub(crate) fn guest(
    config: &SupervisorConfig,
    vm: &Path,
    action: Action,
) -> Result<capsid_protocol::checkpoint::Status> {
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
        GuestResult::Error { message } => Err(Error::internal(message)),
        _ => Err(Error::invalid("unexpected checkpoint barrier response")),
    }
}

pub(crate) fn cancel_capture(
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> Result<()> {
    // No guest barrier or VMM mutation can precede this directory.
    if !vm.join("checkpoint-stage").try_exists()? {
        return Ok(());
    }

    let api = vm.join("api.sock");
    if firecracker::state(&api)? == Some(VmState::Paused) {
        firecracker::set_state(&api, VmState::Resumed)?;
    }

    let status = guest(
        config,
        vm,
        Action::Cancel {
            checkpoint: CheckpointId::from_uuid(intent.id),
        },
    )?;
    if status.phase != Phase::Running {
        return Err(Error::invalid(
            "source checkpoint cancellation was not confirmed",
        ));
    }
    Ok(())
}
