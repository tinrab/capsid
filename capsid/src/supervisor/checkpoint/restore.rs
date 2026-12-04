use std::{
    fs::{self, OpenOptions},
    io,
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    time::{Duration, Instant, SystemTime},
};

use capsid_host::IgnoreNotFound;
use capsid_model::{
    RuntimeMode,
    checkpoint::{Artifact, Manifest},
};
use capsid_protocol::{
    AttemptId, CheckpointId,
    checkpoint::{Action, Phase},
};
use capsid_vmm::{firecracker, firecracker::VmState};

use super::{capture, directory, open_file, validate, verify_manifest};
use crate::{
    error::{Error, Result},
    supervisor::SupervisorConfig,
};

const LOAD_TIMEOUT: Duration = Duration::from_secs(10);
const API_POLL_INTERVAL: Duration = Duration::from_millis(20);
const BIND_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) fn release_inputs(root: &Path, config: &SupervisorConfig) -> Result<()> {
    let vm = capsid_vmm::directory(root, &config.launch());
    // Snapshot clones link restore-memory and restore-machine too.
    let mut files = vec![
        "checkpoint-stage/memory",
        "checkpoint-stage/machine",
        "restore-memory",
        "restore-machine",
    ];
    if config.restore.is_some() {
        files.extend(["restore-private", "private.ext4"]);
    }

    for name in files {
        fs::remove_file(vm.join(name)).ignore_not_found()?;
    }

    if vm.try_exists()? {
        if vm.join("checkpoint-stage").try_exists()? {
            capsid_host::sync_directory(vm.join("checkpoint-stage"))?;
        }

        capsid_host::sync_directory(vm)?;
    }
    Ok(())
}

pub(crate) fn prepare(root: &Path, config: &SupervisorConfig, vm: &Path) -> Result<()> {
    validate(config)?;
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::invalid("missing restore intent"))?;
    let directory = directory(root, restore.checkpoint);
    let manifest: Manifest = capsid_host::read_json(&directory.join("manifest.json"))?;
    // A fork runs the captured spec under its own name.
    let mut spec = manifest.spec.clone();
    spec.name = config.spec.name.clone();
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
    for (source, name, expected) in [
        (directory.join("memory"), "restore-memory", &manifest.memory),
        (
            directory.join("machine"),
            "restore-machine",
            &manifest.machine_state,
        ),
        (
            directory.join("private.ext4"),
            "restore-private",
            &manifest.private_disk,
        ),
    ] {
        copy(&source, &vm.join(name), expected)?;
    }

    for name in ["restore-memory", "restore-machine"] {
        let file = open_file(&vm.join(name))?;
        if config.mode == RuntimeMode::Jailed {
            capsid_host::fchown_nobody(&file)?;
        }

        file.set_permissions(fs::Permissions::from_mode(0o400))?;
    }

    if config.mode == RuntimeMode::Jailed {
        let file = open_file(&vm.join("restore-private"))?;
        capsid_host::fchown_nobody(&file)?;
    }

    let private = root.join("instances").join(config.instance.to_string());
    capsid_host::rename_durable(&vm.join("restore-private"), &private.join("private.ext4"))?;
    Ok(())
}

// verify_manifest hashed the checkpoint's files just before; their size
// guards the clone against a file replaced in between.
fn copy(source: &Path, target: &Path, expected: &Artifact) -> Result<()> {
    let source = open_file(source)?;
    if source.metadata()?.len() != expected.size_bytes {
        return Err(Error::invalid("checkpoint file changed during restore"));
    }

    let target = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(target)?;
    capsid_host::clone_file(&source, &target)?;
    Ok(target.sync_all()?)
}

pub(crate) fn load(config: &SupervisorConfig, vm: &Path) -> Result<()> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::invalid("missing restore intent"))?;
    resume(
        config,
        vm,
        CheckpointId::from_uuid(restore.checkpoint),
        restore.source_attempt,
        restore.fork,
    )
}

// Loads restore-machine and restore-memory from the VM root, rebinds the guest
// to this attempt, and releases the tasks its barrier stopped.
pub(crate) fn resume(
    config: &SupervisorConfig,
    vm: &Path,
    checkpoint: CheckpointId,
    source_attempt: AttemptId,
    fork: bool,
) -> Result<()> {
    let deadline = Instant::now() + LOAD_TIMEOUT;
    let api = vm.join("api.sock");
    capsid_host::poll_until(LOAD_TIMEOUT, API_POLL_INTERVAL, || {
        Ok::<_, io::Error>(api.try_exists()?.then_some(()))
    })?
    .ok_or_else(|| Error::timed_out("restored VMM API startup timed out"))?;

    let file = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            name.to_owned()
        }
    };
    firecracker::load_snapshot(
        &api,
        &file("restore-machine"),
        &file("restore-memory"),
        &file("vsock.sock"),
    )?;
    // All application tasks were stopped by guest PID 1 before capture. Resume
    // the VCPUs to rebind that agent before releasing any application task.
    firecracker::set_state(&api, VmState::Resumed)?;
    capsid_host::poll_until(
        deadline.saturating_duration_since(Instant::now()),
        BIND_POLL_INTERVAL,
        || {
            Ok::<_, Error>(
                capture::guest(
                    config,
                    vm,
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

    let status = capture::guest(config, vm, Action::Resume { checkpoint })?;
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
    u64::try_from(elapsed.as_nanos()).map_err(|_| Error::internal("host clock is out of range"))
}
