//! Prepare isolated restore inputs and resume the guest behind its identity barrier.

use super::{Manifest, TIMEOUT, capture, directory, firecracker, invalid, open_file, validate};
use crate::{
    host,
    supervisor::{RuntimeMode, SupervisorConfig},
};
use cell_protocol::checkpoint::{Action, Phase};
use sha2::{Digest as _, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    thread,
    time::{Duration, Instant},
};

pub(crate) use super::RestoreSource as Intent;

/// Called only after the worker proves the attempt and all disk writers terminated.
pub(crate) fn release_inputs(root: &Path, config: &SupervisorConfig) -> io::Result<()> {
    let vm = crate::supervisor::runtime_dir(root, config);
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
        match fs::remove_file(vm.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    if vm.try_exists()? {
        if vm.join("checkpoint-stage").try_exists()? {
            File::open(vm.join("checkpoint-stage"))?.sync_all()?;
        }
        File::open(vm)?.sync_all()?;
    }
    Ok(())
}

pub(crate) fn prepare(root: &Path, config: &SupervisorConfig, vm: &Path) -> io::Result<()> {
    validate(config)?;
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| invalid("missing restore intent"))?;
    let directory = directory(root, restore.checkpoint);
    let manifest: Manifest = host::read_json(&directory.join("manifest.json"))?;
    if manifest.id != restore.checkpoint
        || manifest.instance != config.instance
        || manifest.source_attempt != restore.source_attempt
        || manifest.source_attempt == config.attempt
        || manifest.spec != config.spec
        || manifest.mode != config.mode
    {
        return Err(invalid(
            "checkpoint does not authorize this instance, attempt, or configuration",
        ));
    }
    manifest.verify(root, &config.runtime.firecracker()?.firecracker)?;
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
            rustix::fs::fchown(
                &file,
                Some(rustix::fs::Uid::from_raw(65534)),
                Some(rustix::fs::Gid::from_raw(65534)),
            )?;
        }
        file.set_permissions(fs::Permissions::from_mode(0o400))?;
    }
    if config.mode == RuntimeMode::Jailed {
        let file = open_file(&vm.join("restore-private"))?;
        rustix::fs::fchown(
            &file,
            Some(rustix::fs::Uid::from_raw(65534)),
            Some(rustix::fs::Gid::from_raw(65534)),
        )?;
    }
    let private = root.join("instances").join(config.instance.to_string());
    fs::rename(vm.join("restore-private"), private.join("private.ext4"))?;
    File::open(private)?.sync_all()?;
    File::open(vm)?.sync_all()?;
    Ok(())
}

fn copy(source: &Path, target: &Path, expected: &super::Artifact) -> io::Result<()> {
    let mut source = open_file(source)?.take(expected.size_bytes.saturating_add(1));
    let mut target = OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(target)?;
    let deadline = Instant::now() + TIMEOUT;
    let mut buffer = [0; 1024 * 1024];
    let mut copied = 0_u64;
    let mut digest = Sha256::new();
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "checkpoint restore copy deadline expired",
            ));
        }
        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        copied += count as u64;
        if copied > expected.size_bytes {
            return Err(invalid("checkpoint file grew during restore"));
        }
        digest.update(&buffer[..count]);
        target.write_all(&buffer[..count])?;
    }
    if copied != expected.size_bytes || format!("{:x}", digest.finalize()) != expected.sha256 {
        return Err(invalid("checkpoint file changed during restore"));
    }
    target.sync_all()
}

pub(crate) fn load(config: &SupervisorConfig, vm: &Path) -> io::Result<()> {
    let restore = config
        .restore
        .as_ref()
        .ok_or_else(|| invalid("missing restore intent"))?;
    let deadline = Instant::now() + Duration::from_secs(10);
    let api = vm.join("api.sock");
    while !api.try_exists()? {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "restored VMM API did not become available",
            ));
        }
        thread::sleep(Duration::from_millis(20));
    }
    let file = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            name.to_owned()
        }
    };
    firecracker::request(
        &api,
        "PUT",
        "/snapshot/load",
        &serde_json::json!({
            "snapshot_path":file("restore-machine"), "mem_backend":{"backend_type":"File","backend_path":file("restore-memory")},
            "resume_vm":false, "vsock_override":{"uds_path":file("vsock.sock")}
        }),
    )?;
    // All application tasks were stopped by guest PID 1 before capture. Resume
    // the VCPUs to rebind that agent before releasing any application task.
    firecracker::request(
        &api,
        "PATCH",
        "/vm",
        &serde_json::json!({"state":"Resumed"}),
    )?;
    loop {
        match capture::guest(
            config,
            vm,
            Action::Bind {
                checkpoint: restore.checkpoint.to_string(),
                attempt: config.attempt.to_string(),
            },
        ) {
            Ok(status)
                if status.phase == Phase::Bound
                    && status.checkpoint == restore.checkpoint.to_string()
                    && status.source_attempt == restore.source_attempt.to_string() =>
            {
                break;
            }
            _ if Instant::now() < deadline => thread::sleep(Duration::from_millis(50)),
            _ => {
                return Err(invalid(
                    "restored guest did not bind to the accepted new attempt",
                ));
            }
        }
    }
    let status = capture::guest(
        config,
        vm,
        Action::Resume {
            checkpoint: restore.checkpoint.to_string(),
        },
    )?;
    if status.phase != Phase::Running {
        return Err(invalid(
            "restored guest did not release its application barrier",
        ));
    }
    Ok(())
}
