mod api;
mod config;

use std::{
    env,
    fs::{self, File, OpenOptions},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{self, Command},
};

pub(crate) use api::{VmState, create_snapshot, load_snapshot, set_state, state};
use cell_model::{DiskStagingId, EgressPolicy};
use cell_protocol::boot::Platform;
pub(crate) use config::{Drive, VmConfig};
use rustix::fs::MetadataExt;
use serde::{Deserialize, Serialize};

use crate::{
    disk::DiskClaims,
    error::{Error, Result},
    host::{
        self, StateLayout,
        internal::{Invocation, Task},
        systemd,
    },
    image::PreparedImage,
    runtime::{self, LaunchSpec, Purpose, RuntimeMode},
    volume,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Firecracker {
    pub firecracker: PathBuf,

    pub jailer: PathBuf,
}

impl Firecracker {
    // Tools bundled with an installed release win over those on PATH.
    pub fn locate(bundled: Option<&Path>) -> Result<Self> {
        Ok(Self {
            firecracker: executable("firecracker", bundled)?,
            jailer: executable("jailer", bundled)?,
        })
    }
}

fn executable(name: &str, bundled: Option<&Path>) -> Result<PathBuf> {
    if let Some(path) = bundled
        .map(|directory| directory.join(name))
        .filter(|path| path.is_file())
    {
        return Ok(path);
    }

    let search = env::var_os("PATH").unwrap_or_default();
    for directory in env::split_paths(&search) {
        let path = directory.join(name);
        if path.is_file() {
            return Ok(fs::canonicalize(path)?);
        }
    }
    Err(Error::not_found(format!(
        "missing {name}; enter the host environment"
    )))
}

pub(crate) fn directory(state: &Path, launch: &LaunchSpec<'_>) -> PathBuf {
    match launch.mode {
        RuntimeMode::Jailed => state
            .join("jails/firecracker")
            .join(launch.attempt.to_string())
            .join("root"),
        RuntimeMode::DiagnosticUnjailed => state.attempt(launch.attempt).join("vm"),
    }
}

// Creates the VM root with its boot files and returns it.
pub(crate) fn stage(state: &Path, launch: &LaunchSpec<'_>) -> Result<PathBuf> {
    let root = directory(state, launch);
    host::private_directory(&root)?;
    validate_private_attachment(launch)?;
    link_boot_files(state, launch, &root)?;
    Ok(root)
}

// Links the private disk into the VM root and writes the VMM configuration.
pub(crate) fn configure(
    state: &Path,
    launch: &LaunchSpec<'_>,
    root: &Path,
    disk: &Path,
) -> Result<()> {
    if !root.join("private.ext4").exists() {
        fs::hard_link(disk, root.join("private.ext4"))?;
    }
    vm_config(state, launch, root)?.write(&root.join("config.json"))
}

fn validate_private_attachment(launch: &LaunchSpec<'_>) -> Result<()> {
    match (&launch.spec.private_network, launch.private_context) {
        (None, None) => Ok(()),
        (Some(attachment), Some(context))
            if context.instance == launch.instance
                && context.attempt == launch.attempt
                && &context.attachment == attachment =>
        {
            context.network.validate_attachment(attachment)
        }
        _ => Err(Error::internal(
            "private attachment does not match trusted launch context",
        )),
    }
}

fn link_boot_files(state: &Path, launch: &LaunchSpec<'_>, root: &Path) -> Result<()> {
    let image = PreparedImage::load(
        &state
            .join("images")
            .join(&launch.spec.image)
            .join("prepared.json"),
    )?;
    // A file-management boot runs its own kernel and runtime instead of the image's.
    let management = match launch.purpose {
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
    let kernel = root.join("vmlinux");
    let runtime = root.join("runtime.ext4");
    match management {
        Some(assets) => {
            if !kernel.exists() {
                assets.kernel.install(&kernel)?;
            }
            if !runtime.exists() {
                assets.runtime.install(&runtime)?;
            }
        }
        None => {
            if !kernel.exists() {
                fs::hard_link(image.kernel.path(), &kernel)?;
            }
            if !runtime.exists() {
                fs::hard_link(image.runtime.path(), &runtime)?;
            }
        }
    }

    let application = root.join("application.ext4");
    if !application.exists() {
        fs::hard_link(image.application.path(), &application)?;
    }
    Ok(())
}

pub(crate) fn format_private_disk(
    state: &Path,
    launch: &LaunchSpec<'_>,
    claims: &mut DiskClaims,
    private: &Path,
    disk: &Path,
) -> Result<()> {
    let size = u64::from(launch.spec.resources.writable_mib) * 1024 * 1024;
    let staging_id = DiskStagingId::new();
    let staging = private.join(format!("private-{staging_id}.ext4.tmp"));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&staging)?;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, size)?;
    file.sync_all()?;
    let owner = host::process_identity(process::id())?;
    // Preserve the exact executable inode even during a developer rebuild.
    let mut command = Invocation::new(
        state,
        Task::FormatPrivateDisk {
            instance: launch.instance,
            attempt: launch.attempt,
            staging: staging_id,
            owner,
        },
    )
    .command("/proc/self/exe");
    claims.format(state, &mut command)?;
    rustix::fs::fallocate(&file, rustix::fs::FallocateFlags::empty(), 0, size)?;
    if file.metadata()?.blocks().saturating_mul(512) < size {
        return Err(Error::internal(
            "private backing did not retain its full physical allocation",
        ));
    }

    if launch.mode == RuntimeMode::Jailed {
        host::chown_nobody(&staging)?;
    }

    fs::set_permissions(&staging, fs::Permissions::from_mode(0o600))?;
    File::open(&staging)?.sync_all()?;
    host::rename_durable(&staging, disk)?;
    Ok(())
}

fn vm_config(state: &Path, launch: &LaunchSpec<'_>, root: &Path) -> Result<VmConfig> {
    let path = |name: &str| {
        if launch.mode == RuntimeMode::Jailed {
            format!("/{name}")
        } else {
            // Relative device paths let snapshots open the matching files in a
            // fresh attempt directory instead of reopening the source's disks.
            name.to_owned()
        }
    };
    let boot = runtime::boot_config(launch, Platform::Vm)?.kernel_argument()?;
    let resources = &launch.spec.resources;
    let mut vm = VmConfig::create(
        path("vmlinux"),
        &boot,
        u64::from(resources.vcpus),
        u64::from(resources.memory_mib),
        path("vsock.sock"),
    )
    .drive(Drive::root("runtime", path("runtime.ext4")))
    .drive(Drive::read_only("application", path("application.ext4")))
    .drive(Drive::writable("private", path("private.ext4")));
    if launch.spec.egress != EgressPolicy::None || launch.private_context.is_some() {
        vm = vm.with_network();
    }

    for (index, mount) in launch.spec.mounts.iter().enumerate() {
        let name = format!("volume-{index}.ext4");
        let backing = volume::directory(state, mount.volume).join("data.ext4");
        if !fs::symlink_metadata(&backing)?.is_file() {
            return Err(Error::internal("volume backing is not a regular file"));
        }

        fs::hard_link(&backing, root.join(&name))?;
        let id = format!("volume-{index}");
        vm = vm.drive(Drive::cached(&id, path(&name), mount.read_only));
    }
    Ok(vm)
}

pub(crate) fn command(
    state: &Path,
    launch: &LaunchSpec<'_>,
    firecracker: &Firecracker,
    root: &Path,
) -> Command {
    match launch.mode {
        RuntimeMode::DiagnosticUnjailed => {
            let mut command = Command::new(&firecracker.firecracker);
            command.args(["--api-sock"]).arg(root.join("api.sock"));
            if !launch.restoring {
                command.arg("--config-file").arg(root.join("config.json"));
            }

            command.current_dir(root);
            command
        }
        RuntimeMode::Jailed => {
            let mut command = Command::new(&firecracker.jailer);
            command
                .arg("--id")
                .arg(launch.attempt.to_string())
                .arg("--exec-file")
                .arg(&firecracker.firecracker)
                .arg("--uid")
                .arg(host::NOBODY.to_string())
                .arg("--gid")
                .arg(host::NOBODY.to_string())
                .args(["--cgroup-version", "2", "--parent-cgroup"])
                .arg(systemd::slice_cgroup(launch.attempt))
                .arg("--chroot-base-dir")
                .arg(state.join("jails"))
                .args(["--", "--api-sock", "/api.sock"]);
            if !launch.restoring {
                command.args(["--config-file", "/config.json"]);
            }
            command
        }
    }
}

pub(crate) fn flush(state: &Path, launch: &LaunchSpec<'_>) -> Result<()> {
    // Flush the owned backing file after the VMM has ceased writing. This
    // also makes a completed receipt durable when a new management boot
    // retrieves it without publishing another file.
    let backing = File::from(rustix::fs::open(
        state
            .join("instances")
            .join(launch.instance.to_string())
            .join("private.ext4"),
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )?);
    if !backing.metadata()?.is_file() {
        return Err(Error::internal(
            "private disk backing is not a regular file",
        ));
    }

    backing.sync_all()?;
    for mount in &launch.spec.mounts {
        let file = File::from(rustix::fs::open(
            volume::directory(state, mount.volume).join("data.ext4"),
            rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
            rustix::fs::Mode::empty(),
        )?);
        if !file.metadata()?.is_file() {
            return Err(Error::internal("volume backing is not a regular file"));
        }

        file.sync_all()?;
    }
    Ok(())
}
