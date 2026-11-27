mod api;
mod config;

use std::{
    env,
    fs::{self, File},
    path::{Path, PathBuf},
    process::Command,
};

pub(crate) use api::{VmState, create_snapshot, load_snapshot, set_state, state};
use cell_host::{StateLayout, systemd};
use cell_model::{AttemptId, RuntimeMode};
use cell_protocol::boot::{Network, Platform};
pub(crate) use config::{Drive, VmConfig};
use serde::{Deserialize, Serialize};

use crate::{
    error::{Error, Result},
    runtime::{self, BootFiles, LaunchSpec},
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
pub(crate) fn stage(state: &Path, launch: &LaunchSpec<'_>, files: &BootFiles) -> Result<PathBuf> {
    let root = directory(state, launch);
    cell_host::private_directory(&root)?;
    for (artifact, name) in [
        (&files.kernel, "vmlinux"),
        (&files.runtime, "runtime.ext4"),
        (&files.application, "application.ext4"),
    ] {
        let target = root.join(name);
        if !target.exists() {
            artifact.install(&target)?;
        }
    }
    Ok(root)
}

// Links the private disk into the VM root and writes the VMM configuration.
pub(crate) fn configure(
    launch: &LaunchSpec<'_>,
    files: &BootFiles,
    root: &Path,
    disk: &Path,
) -> Result<()> {
    if !root.join("private.ext4").exists() {
        fs::hard_link(disk, root.join("private.ext4"))?;
    }
    vm_config(launch, files, root)?.write(&root.join("config.json"))
}

fn vm_config(launch: &LaunchSpec<'_>, files: &BootFiles, root: &Path) -> Result<VmConfig> {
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
    if launch.network != Network::Isolated {
        vm = vm.with_network();
    }

    if files.volumes.len() != launch.spec.mounts.len() {
        return Err(Error::internal(
            "volume backings do not match the instance mounts",
        ));
    }

    for (index, (mount, backing)) in launch.spec.mounts.iter().zip(&files.volumes).enumerate() {
        let name = format!("volume-{index}.ext4");
        if !fs::symlink_metadata(backing)?.is_file() {
            return Err(Error::internal("volume backing is not a regular file"));
        }

        fs::hard_link(backing, root.join(&name))?;
        let id = format!("volume-{index}");
        vm = vm.drive(Drive::cached(&id, path(&name), mount.read_only));
    }
    Ok(vm)
}

// The VMM files a command names: jailed VMMs see them at the chroot root.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VmmFiles {
    pub api_socket: bool,

    pub config_file: bool,
}

impl Firecracker {
    pub(crate) fn command(
        &self,
        state: &Path,
        mode: RuntimeMode,
        attempt: AttemptId,
        root: &Path,
        files: VmmFiles,
    ) -> Command {
        let file = |name: &str| match mode {
            RuntimeMode::Jailed => PathBuf::from("/").join(name),
            RuntimeMode::DiagnosticUnjailed => root.join(name),
        };
        let mut command = match mode {
            RuntimeMode::DiagnosticUnjailed => Command::new(&self.firecracker),
            RuntimeMode::Jailed => {
                let mut command = Command::new(&self.jailer);
                command
                    .arg("--id")
                    .arg(attempt.to_string())
                    .arg("--exec-file")
                    .arg(&self.firecracker)
                    .arg("--uid")
                    .arg(cell_host::NOBODY.to_string())
                    .arg("--gid")
                    .arg(cell_host::NOBODY.to_string())
                    .args(["--cgroup-version", "2", "--parent-cgroup"])
                    .arg(systemd::slice_cgroup(attempt))
                    .arg("--chroot-base-dir")
                    .arg(state.join("jails"))
                    .arg("--");
                command
            }
        };
        if files.api_socket {
            command.arg("--api-sock").arg(file("api.sock"));
        } else {
            command.arg("--no-api");
        }

        if files.config_file {
            command.arg("--config-file").arg(file("config.json"));
        }

        if mode == RuntimeMode::DiagnosticUnjailed {
            command.current_dir(root);
        }
        command
    }
}

pub(crate) fn flush(private: &Path, volumes: &[PathBuf]) -> Result<()> {
    // Flush the owned backing file after the VMM has ceased writing. This
    // also makes a completed receipt durable when a new management boot
    // retrieves it without publishing another file.
    let backing = File::from(rustix::fs::open(
        private,
        rustix::fs::OFlags::RDONLY | rustix::fs::OFlags::CLOEXEC | rustix::fs::OFlags::NOFOLLOW,
        rustix::fs::Mode::empty(),
    )?);
    if !backing.metadata()?.is_file() {
        return Err(Error::internal(
            "private disk backing is not a regular file",
        ));
    }

    backing.sync_all()?;
    for volume in volumes {
        let file = File::from(rustix::fs::open(
            volume,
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
