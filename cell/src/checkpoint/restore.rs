use std::{
    fs::{self, OpenOptions},
    io::{self, Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    time::{Duration, Instant},
};

use cell_host::IgnoreNotFound;
use cell_model::{
    RuntimeMode,
    checkpoint::{Artifact, Manifest},
};
use cell_protocol::{
    CheckpointId, Hasher,
    checkpoint::{Action, Phase},
};

use super::{TIMEOUT, capture, directory, open_file, validate, verify_manifest};
use crate::{
    error::{Error, Result},
    runtime::{self, firecracker, firecracker::VmState},
    supervisor::SupervisorConfig,
};

const LOAD_TIMEOUT: Duration = Duration::from_secs(10);
const API_POLL_INTERVAL: Duration = Duration::from_millis(20);
const BIND_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(crate) fn release_inputs(root: &Path, config: &SupervisorConfig) -> Result<()> {
    let vm = runtime::directory(root, &config.launch());
    let mut files = vec!["checkpoint-stage/memory", "checkpoint-stage/machine"];
    if config.restore.is_some() {
        files.extend([
            "restore-memory",
            "restore-machine",
            "restore-private",
            "private.ext4",
        ]);
    }

    for name in files {
        fs::remove_file(vm.join(name)).ignore_not_found()?;
    }

    if vm.try_exists()? {
        if vm.join("checkpoint-stage").try_exists()? {
            cell_host::sync_directory(vm.join("checkpoint-stage"))?;
        }

        cell_host::sync_directory(vm)?;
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
    let manifest: Manifest = cell_host::read_json(&directory.join("manifest.json"))?;
    if manifest.id != restore.checkpoint
        || manifest.instance != config.instance
        || manifest.source_attempt != restore.source_attempt
        || manifest.source_attempt == config.attempt
        || manifest.spec != config.spec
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
            cell_host::fchown_nobody(&file)?;
        }

        file.set_permissions(fs::Permissions::from_mode(0o400))?;
    }

    if config.mode == RuntimeMode::Jailed {
        let file = open_file(&vm.join("restore-private"))?;
        cell_host::fchown_nobody(&file)?;
    }

    let private = root.join("instances").join(config.instance.to_string());
    cell_host::rename_durable(&vm.join("restore-private"), &private.join("private.ext4"))?;
    Ok(())
}

fn copy(source: &Path, target: &Path, expected: &Artifact) -> Result<()> {
    let mut source = open_file(source)?.take(expected.size_bytes.saturating_add(1));
    let mut target = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(target)?;
    let deadline = Instant::now() + TIMEOUT;
    let mut buffer = [0; 1024 * 1024];
    let mut copied = 0_u64;
    let mut hasher = Hasher::default();
    loop {
        if Instant::now() >= deadline {
            return Err(Error::timed_out("checkpoint restore copy deadline expired"));
        }

        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }

        copied += count as u64;
        if copied > expected.size_bytes {
            return Err(Error::invalid("checkpoint file grew during restore"));
        }

        hasher.update(&buffer[..count]);
        target.write_all(&buffer[..count])?;
    }

    if copied != expected.size_bytes || hasher.digest() != expected.digest {
        return Err(Error::invalid("checkpoint file changed during restore"));
    }
    Ok(target.sync_all()?)
}

pub(crate) fn load(config: &SupervisorConfig, vm: &Path) -> Result<()> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| Error::invalid("missing restore intent"))?;
    let checkpoint = CheckpointId::from_uuid(restore.checkpoint);
    let deadline = Instant::now() + LOAD_TIMEOUT;
    let api = vm.join("api.sock");
    cell_host::poll_until(LOAD_TIMEOUT, API_POLL_INTERVAL, || {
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
    cell_host::poll_until(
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
                    },
                )
                .ok()
                .filter(|status| {
                    status.phase == Phase::Bound
                        && status.checkpoint == checkpoint
                        && status.source_attempt == restore.source_attempt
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
