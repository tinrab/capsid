//! Firecracker microVMs, run directly or under the jailer.

use std::{
    fs::{self, File, OpenOptions},
    io,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{self, Command},
};

use rustix::fs::MetadataExt;
use serde::{Deserialize, Serialize};

use crate::{
    disk::DiskClaims,
    domain::DiskStagingId,
    egress::EgressPolicy,
    host,
    image::PreparedImage,
    runtime,
    supervisor::{Purpose, RuntimeMode, SupervisorConfig, private_directory},
    template::files,
    volume_jobs,
};
use cell_protocol::boot::Platform;

/// Host-selected Firecracker binaries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Firecracker {
    /// Validated static Firecracker binary.
    pub firecracker: PathBuf,
    /// Matching jailer.
    pub jailer: PathBuf,
}

/// The VM's private directory: the jail root, or a directory beside the attempt.
pub(crate) fn directory(state: &Path, config: &SupervisorConfig) -> PathBuf {
    match config.mode {
        RuntimeMode::Jailed => state
            .join("jails/firecracker")
            .join(config.attempt.to_string())
            .join("root"),
        RuntimeMode::DiagnosticUnjailed => state
            .join("attempts")
            .join(config.attempt.to_string())
            .join("vm"),
    }
}

/// Write the VM configuration, disks, and boot assets before launch.
pub(crate) fn prepare(
    state: &Path,
    config: &SupervisorConfig,
    claims: &mut DiskClaims,
) -> io::Result<()> {
    let root = directory(state, config);
    private_directory(&root)?;
    let image = PreparedImage::load(
        &state
            .join("images")
            .join(&config.spec.image)
            .join("prepared.json"),
    )
    .map_err(io::Error::other)?;
    match (&config.spec.private_network, &config.private_context) {
        (None, None) => {}
        (Some(attachment), Some(context))
            if context.instance == config.instance
                && context.attempt == config.attempt
                && &context.attachment == attachment =>
        {
            context.network.validate_attachment(attachment)?;
        }
        _ => {
            return Err(io::Error::other(
                "private attachment does not match trusted launch context",
            ));
        }
    }
    let assets = match &config.purpose {
        Purpose::Files {
            runtime: Some(runtime),
            ..
        } => {
            runtime.kernel.verify()?;
            runtime.runtime.verify()?;
            Some(runtime)
        }
        _ => None,
    };
    for (source, name) in [
        (
            assets
                .as_ref()
                .map_or(image.kernel.path(), |a| a.kernel.path.as_path()),
            "vmlinux",
        ),
        (
            assets
                .as_ref()
                .map_or(image.runtime.path(), |a| a.runtime.path.as_path()),
            "runtime.ext4",
        ),
        (image.application.path(), "application.ext4"),
    ] {
        let target = root.join(name);
        if !target.exists() {
            match (name, assets) {
                ("vmlinux", Some(assets)) => assets.kernel.install(&target)?,
                ("runtime.ext4", Some(assets)) => assets.runtime.install(&target)?,
                _ => fs::hard_link(source, &target)?,
            }
        }
    }
    let private = state.join("instances").join(config.instance.to_string());
    private_directory(&private)?;
    if config.restore.is_some() {
        crate::checkpoint::restore::prepare(state, config, &root)?;
    }
    let disk = private.join("private.ext4");
    if (config.require_existing_disk || matches!(config.purpose, Purpose::Files { .. }))
        && !disk.try_exists()?
    {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "retained instance writable disk is missing; refusing to create an empty replacement",
        ));
    }
    if !disk.exists()
        && let Some(template) = config.template
    {
        files::instantiate(state, template, &config.spec, &disk)?;
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &disk,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
            File::open(&disk)?.sync_all()?;
        }
    }
    if !disk.exists() {
        let staging_id = DiskStagingId::new();
        let staging = private.join(format!("private-{staging_id}.ext4.tmp"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&staging)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        file.sync_all()?;
        let owner = host::process_identity(process::id())?;
        // Preserve the exact executable inode even during a developer rebuild.
        let mut command = Command::new("/proc/self/exe");
        command
            .args(["internal", "format-private-disk"])
            .arg("--state-dir")
            .arg(state)
            .arg("--attempt")
            .arg(config.attempt.to_string())
            .arg("--instance")
            .arg(config.instance.to_string())
            .arg("--staging")
            .arg(staging_id.to_string())
            .arg("--owner-pid")
            .arg(owner.pid.to_string())
            .arg("--owner-start-ticks")
            .arg(owner.start_ticks.to_string());
        claims.format(state, &mut command)?;
        rustix::fs::fallocate(
            &file,
            rustix::fs::FallocateFlags::empty(),
            0,
            u64::from(config.spec.resources.writable_mib) * 1024 * 1024,
        )?;
        if file.metadata()?.blocks().saturating_mul(512)
            < u64::from(config.spec.resources.writable_mib) * 1024 * 1024
        {
            return Err(io::Error::other(
                "private backing did not retain its full physical allocation",
            ));
        }
        if config.mode == RuntimeMode::Jailed {
            rustix::fs::chown(
                &staging,
                Some(rustix::process::Uid::from_raw(65534)),
                Some(rustix::process::Gid::from_raw(65534)),
            )?;
        }
        fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
        File::open(&staging)?.sync_all()?;
        fs::rename(&staging, &disk)?;
        File::open(&private)?.sync_all()?;
    }
    if !root.join("private.ext4").exists() {
        fs::hard_link(&disk, root.join("private.ext4"))?;
    }
    let path = |name: &str| {
        if config.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            // Relative device paths let snapshots open the matching files in a
            // fresh attempt directory instead of reopening the source's disks.
            name.to_owned()
        }
    };
    let boot = runtime::boot_config(config, Platform::Vm)?.kernel_argument()?;
    let mut json = serde_json::json!({
        "boot-source": {"kernel_image_path": path("vmlinux"), "boot_args": format!("console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda ro init=/init {boot}")},
        "machine-config": {"vcpu_count": config.spec.resources.vcpus, "mem_size_mib": config.spec.resources.memory_mib},
        "drives": [
            {"drive_id":"runtime","path_on_host":path("runtime.ext4"),"is_root_device":true,"is_read_only":true},
            {"drive_id":"application","path_on_host":path("application.ext4"),"is_root_device":false,"is_read_only":true},
            {"drive_id":"private","path_on_host":path("private.ext4"),"is_root_device":false,"is_read_only":false,"cache_type":"Writeback"}
        ],
        "vsock":{"guest_cid":3,"uds_path":path("vsock.sock")}
    });
    if config.spec.egress != EgressPolicy::None || config.private_context.is_some() {
        json["network-interfaces"] = serde_json::json!([{"iface_id":"eth0","host_dev_name":"guest0","guest_mac":"02:fc:00:00:00:02"}]);
    }
    for (index, mount) in config.spec.mounts.iter().enumerate() {
        let name = format!("volume-{index}.ext4");
        let backing = volume_jobs::directory(state, mount.volume).join("data.ext4");
        if !fs::symlink_metadata(&backing)?.is_file() {
            return Err(io::Error::other("volume backing is not a regular file"));
        }
        fs::hard_link(&backing, root.join(&name))?;
        json["drives"].as_array_mut().ok_or_else(|| io::Error::other("missing VM drives"))?.push(serde_json::json!({
            "drive_id":format!("volume-{index}"),"path_on_host":path(&name),"is_root_device":false,"is_read_only":mount.read_only,"cache_type":"Writeback"
        }));
    }
    host::atomic_json(&root.join("config.json"), &json)?;
    fs::set_permissions(root.join("config.json"), fs::Permissions::from_mode(0o444))?;
    Ok(())
}

/// The VMM command for an attempt whose directory is `root`.
pub(crate) fn command(
    state: &Path,
    config: &SupervisorConfig,
    firecracker: &Firecracker,
    root: &Path,
) -> Command {
    match config.mode {
        RuntimeMode::DiagnosticUnjailed => {
            let mut command = Command::new(&firecracker.firecracker);
            command.args(["--api-sock"]).arg(root.join("api.sock"));
            if config.restore.is_none() {
                command.arg("--config-file").arg(root.join("config.json"));
            }
            command.current_dir(root);
            command
        }
        RuntimeMode::Jailed => {
            let mut command = Command::new(&firecracker.jailer);
            command
                .arg("--id")
                .arg(config.attempt.to_string())
                .arg("--exec-file")
                .arg(&firecracker.firecracker)
                .args([
                    "--uid",
                    "65534",
                    "--gid",
                    "65534",
                    "--cgroup-version",
                    "2",
                    "--parent-cgroup",
                ])
                .arg(format!("system.slice/{}", config.attempt.unit_name()))
                .arg("--chroot-base-dir")
                .arg(state.join("jails"))
                .args(["--", "--api-sock", "/api.sock"]);
            if config.restore.is_none() {
                command.args(["--config-file", "/config.json"]);
            }
            command
        }
    }
}

/// Flush disk backings after the VMM has exited.
pub(crate) fn flush(state: &Path, config: &SupervisorConfig) -> io::Result<()> {
    // Flush the owned backing file after the VMM has ceased writing. This
    // also makes a completed receipt durable when a new management boot
    // retrieves it without publishing another file.
    let backing = File::from(rustix::fs::open(
        state
            .join("instances")
            .join(config.instance.to_string())
            .join("private.ext4"),
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )?);
    if !backing.metadata()?.is_file() {
        return Err(io::Error::other(
            "private disk backing is not a regular file",
        ));
    }
    backing.sync_all()?;
    for mount in &config.spec.mounts {
        let file = File::from(rustix::fs::open(
            volume_jobs::directory(state, mount.volume).join("data.ext4"),
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?);
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("volume backing is not a regular file"));
        }
        file.sync_all()?;
    }
    Ok(())
}
