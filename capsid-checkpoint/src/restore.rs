use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use capsid_attempt::SupervisorConfig;
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{
    RuntimeMode,
    checkpoint::{Artifact, Manifest},
};
use capsid_protocol::{
    AttemptId, CheckpointId,
    checkpoint::{Action, Phase},
};
use capsid_runtime::{
    Channel,
    firecracker::{
        self, API_SOCKET, CHECKPOINT_STAGE, PRIVATE_DISK, RESTORE_MACHINE, RESTORE_MEMORY,
        RESTORE_PRIVATE, SNAPSHOT_MACHINE, SNAPSHOT_MEMORY, VSOCK_SOCKET, VmState,
    },
};
use capsid_transfer::{MANIFEST, open_file};

use crate::{
    capture,
    conversion::to_u64,
    manifest::{validate, verify_manifest},
};

pub const LOAD_TIMEOUT: Duration = Duration::from_secs(10);
const API_POLL_INTERVAL: Duration = Duration::from_millis(20);
const BIND_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub fn release_inputs(root: &StateRoot, config: &SupervisorConfig) -> Result<()> {
    let vm = capsid_runtime::directory(root, &config.launch());
    let stage = vm.join(CHECKPOINT_STAGE);
    // Snapshot clones link restore-memory and restore-machine too.
    let mut files = vec![
        stage.join(SNAPSHOT_MEMORY),
        stage.join(SNAPSHOT_MACHINE),
        vm.join(RESTORE_MEMORY),
        vm.join(RESTORE_MACHINE),
    ];
    if config.restore.is_some() {
        files.extend([vm.join(RESTORE_PRIVATE), vm.join(PRIVATE_DISK)]);
    }

    for path in files {
        fs::remove_file(path).ignore_not_found()?;
    }

    if vm.try_exists()? {
        if stage.try_exists()? {
            capsid_host::sync_directory(&stage)?;
        }

        capsid_host::sync_directory(vm)?;
    }
    Ok(())
}

pub fn prepare(root: &StateRoot, config: &SupervisorConfig, vm: &Path) -> Result<()> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::invalid("missing restore intent"))?;
    validate(config, !restore.fork)?;
    let directory = root.checkpoint(restore.checkpoint);
    let manifest: Manifest = capsid_host::read_json(&directory.join(MANIFEST))?;
    // A fork runs the captured spec under its own name, where its own rules put
    // it.
    let mut spec = manifest.spec.clone();
    spec.name = config.spec.name.clone();
    if restore.fork {
        spec.placement = config.spec.placement.clone();
    }

    if manifest.id != restore.checkpoint
        || (manifest.instance != config.instance) != restore.fork
        || manifest.source_attempt != restore.source_attempt
        || manifest.source_attempt == config.attempt
        || spec != config.spec
        || manifest.mode != config.mode
    {
        return Err(Error::invalid(
            "checkpoint does not authorize this instance, attempt, or configuration",
        ));
    }

    verify_manifest(&manifest, root, &config.runtime.firecracker()?.firecracker)?;
    // The VMM maps the memory privately, so every restore can share one file.
    for (source, name) in [
        (SNAPSHOT_MEMORY, RESTORE_MEMORY),
        (SNAPSHOT_MACHINE, RESTORE_MACHINE),
    ] {
        fs::remove_file(vm.join(name)).ignore_not_found()?;
        fs::hard_link(directory.join(source), vm.join(name))?;
    }

    copy(
        &directory.join(PRIVATE_DISK),
        &vm.join(RESTORE_PRIVATE),
        &manifest.private_disk,
    )?;

    for name in [RESTORE_MEMORY, RESTORE_MACHINE] {
        let file = open_file(&vm.join(name))?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&file)?;
        }

        file.set_permissions(fs::Permissions::from_mode(0o400))?;
    }

    if config.mode == RuntimeMode::Jailed {
        let file = open_file(&vm.join(RESTORE_PRIVATE))?;
        capsid_host::fchown_nobody(&file)?;
    }

    capsid_host::rename_durable(
        &vm.join(RESTORE_PRIVATE),
        &root.instance(config.instance).private_disk(),
    )?;
    Ok(())
}

// verify_manifest hashed the checkpoint's files just before; their size
// guards the clone against a file replaced in between.
fn copy(source: &Path, target: &Path, expected: &Artifact) -> Result<()> {
    Ok(capsid_host::clone_private(source, target, Some(expected.size_bytes))?.sync_all()?)
}

pub fn load(config: &SupervisorConfig, vm: &Path) -> Result<()> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::invalid("missing restore intent"))?;
    resume(
        config,
        vm,
        restore.checkpoint,
        restore.source_attempt,
        restore.fork,
    )
}

// Loads restore-machine and restore-memory from the VM root, rebinds the guest
// to this attempt, and releases the tasks its barrier stopped.
pub fn resume(
    config: &SupervisorConfig,
    vm: &Path,
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
    fork: bool,
) -> Result<()> {
    let deadline = Instant::now() + LOAD_TIMEOUT;
    let api = vm.join(API_SOCKET);
    capsid_core::poll_until(LOAD_TIMEOUT, API_POLL_INTERVAL, || {
        Ok::<_, io::Error>(firecracker::listens(&api)?.then_some(()))
    })?
    .ok_or_else(|| Error::timed_out("restored VMM API startup timed out"))?;

    let file = |name: &str| firecracker::guest_path(config.mode, name);
    firecracker::load_snapshot(
        &api,
        &file(RESTORE_MACHINE),
        &file(RESTORE_MEMORY),
        &file(VSOCK_SOCKET),
    )?;
    // All application tasks were stopped by guest PID 1 before capture. Resume
    // the VCPUs to rebind that agent before releasing any application task.
    firecracker::set_state(&api, VmState::Resumed)?;
    rebind(
        config,
        &Channel::in_directory(vm),
        checkpoint,
        source_attempt,
        fork,
        deadline,
    )
}

// Binds a restored guest to this attempt, and releases its tasks.
pub fn rebind(
    config: &SupervisorConfig,
    channel: &Channel,
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
    fork: bool,
    deadline: Instant,
) -> Result<()> {
    capsid_core::poll_until(
        deadline.saturating_duration_since(Instant::now()),
        BIND_POLL_INTERVAL,
        || {
            Ok::<_, Error>(
                capture::guest(
                    config,
                    channel,
                    Action::Bind {
                        checkpoint,
                        attempt: config.attempt,
                        realtime_ns: realtime_ns()?,
                        fork,
                    },
                )
                .ok()
                .filter(|status| {
                    status.phase == Phase::Bound
                        && status.checkpoint == checkpoint
                        && status.source_attempt == source_attempt
                }),
            )
        },
    )?
    .ok_or_else(|| Error::invalid("restored guest did not bind to the accepted new attempt"))?;

    let status = capture::guest(config, channel, Action::Resume { checkpoint })?;
    if status.phase != Phase::Running {
        return Err(Error::invalid(
            "restored guest did not release its application barrier",
        ));
    }
    Ok(())
}

fn realtime_ns() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_err(|_| Error::internal("host clock is before the epoch"))?;
    to_u64(elapsed.as_nanos(), "host clock nanoseconds")
}
