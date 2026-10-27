//! Capture is performed only by the source supervisor while it owns all disk writers.

use super::{
    Artifact, CaptureIntent, Manifest, TIMEOUT, VERSION, compatibility, directory, firecracker,
    invalid, open_file, validate,
};
use crate::{
    host,
    supervisor::{self, RuntimeMode, SupervisorConfig},
};
use cell_protocol::{
    GuestAction, GuestResult,
    checkpoint::{Action, Phase},
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read as _, Write as _},
    os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _},
    path::Path,
    time::Instant,
};

pub(crate) fn capture(
    root: &Path,
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> io::Result<Manifest> {
    validate(config)?;
    if intent.version != VERSION
        || intent.instance != config.instance
        || intent.source_attempt != config.attempt
    {
        return Err(invalid(
            "checkpoint intent does not match the owning supervisor",
        ));
    }
    let disk = root
        .join("instances")
        .join(config.instance.to_string())
        .join("private.ext4");
    let private_bytes = open_file(&disk)?.metadata()?.len();
    let memory_bytes = u64::from(config.spec.resources.memory_mib) * 1024 * 1024;
    // Include snapshot staging, publication, and a later writable restore copy.
    let reserved = memory_bytes
        .saturating_mul(2)
        .saturating_add(private_bytes.saturating_mul(2))
        .saturating_add(2 * 1024 * 1024);
    let checkpoints = root.join("checkpoints");
    supervisor::private_directory(&checkpoints)?;
    super::quota::reserve(root, reserved)?;
    let destination = directory(root, intent.id);
    if destination.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "checkpoint capture storage already exists",
        ));
    }
    match host::guest_request(
        &vm.join("vsock.sock"),
        config.attempt,
        "checkpoint-capabilities",
        GuestAction::Capabilities,
    )? {
        GuestResult::Capabilities {
            checkpoint_version: Some(cell_protocol::checkpoint::VERSION),
            ..
        } => {}
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "guest runtime does not support session checkpoints; prepare an image with the current agent",
            ));
        }
    }
    let image = crate::image::PreparedImage::load(
        &root
            .join("images")
            .join(&config.spec.image)
            .join("prepared.json"),
    )
    .map_err(io::Error::other)?;
    let compatibility = compatibility(&config.firecracker)?;
    let kernel = Artifact::inspect(image.kernel.path())?;
    let runtime = Artifact::inspect(image.runtime.path())?;
    let application = Artifact::inspect(image.application.path())?;
    supervisor::private_directory(&destination)?;
    let stage = vm.join("checkpoint-stage");
    if stage.try_exists()? {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "another capture owns the VM snapshot staging directory",
        ));
    }
    supervisor::private_directory(&stage)?;
    if config.mode == RuntimeMode::Jailed {
        rustix::fs::chown(
            &stage,
            Some(rustix::fs::Uid::from_raw(65534)),
            Some(rustix::fs::Gid::from_raw(65534)),
        )?;
    }
    let vm_path = |name| {
        if config.mode == RuntimeMode::Jailed {
            format!("/checkpoint-stage/{name}")
        } else {
            format!("checkpoint-stage/{name}")
        }
    };
    let status = guest(
        config,
        vm,
        Action::Prepare {
            checkpoint: intent.id.to_string(),
        },
    )?;
    if status.phase != Phase::Quiesced
        || status.checkpoint != intent.id.to_string()
        || status.source_attempt != config.attempt.to_string()
    {
        return Err(invalid("guest did not confirm this checkpoint barrier"));
    }
    let api = vm.join("api.sock");
    firecracker::request(&api, "PATCH", "/vm", &serde_json::json!({"state":"Paused"}))?;
    firecracker::request(
        &api,
        "PUT",
        "/snapshot/create",
        &serde_json::json!({"snapshot_type":"Full", "snapshot_path":vm_path("machine"), "mem_file_path":vm_path("memory")}),
    )?;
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
    let source = open_file(&disk)?;
    let mut destination_disk = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(destination.join("private.ext4"))?;
    let deadline = Instant::now() + TIMEOUT;
    let mut source = source.take(private_bytes + 1);
    let mut buffer = [0; 1024 * 1024];
    let mut copied = 0;
    loop {
        if Instant::now() >= deadline {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "checkpoint disk copy deadline expired",
            ));
        }
        let count = source.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        copied += count as u64;
        if copied > private_bytes {
            return Err(invalid("private disk grew during capture"));
        }
        destination_disk.write_all(&buffer[..count])?;
    }
    if copied != private_bytes {
        return Err(invalid("private disk changed during capture"));
    }
    destination_disk.sync_all()?;
    let manifest = Manifest {
        mode: config.mode,
        version: VERSION,
        id: intent.id,
        instance: config.instance,
        source_attempt: config.attempt,
        spec: config.spec.clone(),
        compatibility,
        memory: Artifact::inspect(&destination.join("memory"))?,
        machine_state: Artifact::inspect(&destination.join("machine"))?,
        private_disk: Artifact::inspect(&destination.join("private.ext4"))?,
        kernel,
        runtime,
        application,
    };
    host::atomic_json(&destination.join("manifest.json"), &manifest)?;
    File::open(&destination)?.sync_all()?;
    File::open(&checkpoints)?.sync_all()?;
    Ok(manifest)
}

pub(crate) fn guest(
    config: &SupervisorConfig,
    vm: &Path,
    action: Action,
) -> io::Result<cell_protocol::checkpoint::Status> {
    match host::guest_request_timeout(
        &vm.join("vsock.sock"),
        config.attempt,
        "checkpoint-barrier",
        GuestAction::Checkpoint {
            version: cell_protocol::checkpoint::VERSION,
            action,
        },
        TIMEOUT,
    )? {
        GuestResult::Checkpoint { status }
            if status.version == cell_protocol::checkpoint::VERSION
                && status.attempt == config.attempt.to_string() =>
        {
            Ok(status)
        }
        GuestResult::Error { message } => Err(io::Error::other(message)),
        _ => Err(invalid("unexpected checkpoint barrier response")),
    }
}

pub(crate) fn cancel_capture(
    config: &SupervisorConfig,
    vm: &Path,
    intent: &CaptureIntent,
) -> io::Result<()> {
    // No guest barrier or VMM mutation can precede this directory.
    if !vm.join("checkpoint-stage").try_exists()? {
        return Ok(());
    }
    let api = vm.join("api.sock");
    let state = firecracker::request(&api, "GET", "/", &serde_json::Value::Null)?;
    if state.get("state").and_then(serde_json::Value::as_str) == Some("Paused") {
        firecracker::request(
            &api,
            "PATCH",
            "/vm",
            &serde_json::json!({"state":"Resumed"}),
        )?;
    }
    let status = guest(
        config,
        vm,
        Action::Cancel {
            checkpoint: intent.id.to_string(),
        },
    )?;
    if status.phase != Phase::Running {
        return Err(invalid("source checkpoint cancellation was not confirmed"));
    }
    Ok(())
}
