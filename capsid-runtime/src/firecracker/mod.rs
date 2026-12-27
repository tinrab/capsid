mod api;
mod config;
mod confine;
mod lent;

use std::{
    fs::{self, File, OpenOptions},
    iter,
    path::{Path, PathBuf},
    process::Command,
};

pub use api::{
    MemorySource, SnapshotType, VmState, balloon_mib, create_snapshot, listens, load_snapshot,
    set_balloon, set_state, set_state_within,
};
use capsid_core::files;
use capsid_host::{StateRoot, systemd::Units, userfault};
use capsid_model::{AttemptId, RuntimeMode};
use capsid_protocol::{
    ContentDigest,
    boot::{Network, Platform},
};
use capsid_task::{Invocation, Task};
pub use config::{Drive, VmConfig};
pub use confine::confine;
use confine::{DEVICES, TUN, USERFAULTFD};
pub use lent::{LentMemory, lend_memory};
use rustix::fs::{Mode, OFlags, open};
use serde::{Deserialize, Serialize};

use crate::{Artifact, BootFiles, Error, LaunchSpec, Result, boot_config};

// The Firecracker release that prepared images and `capsid doctor` expect.
pub const VERSION: &str = "1.17.0";

// File names inside a VM root, which a jailed VMM sees at its chroot root.
pub const KERNEL: &str = "vmlinux";

pub const RUNTIME_DISK: &str = "runtime.ext4";

pub const APPLICATION_DISK: &str = "application.ext4";

pub const PRIVATE_DISK: &str = "private.ext4";

pub const CONFIG: &str = "config.json";

pub const API_SOCKET: &str = "api.sock";

pub const VSOCK_SOCKET: &str = "vsock.sock";

// The page server's socket, which a restore's VMM connects to for its memory.
pub const MEMORY_SOCKET: &str = "memory.sock";

// The directory a capture writes its snapshot into, and the snapshot copies
// a restore loads from.
pub const CHECKPOINT_STAGE: &str = "checkpoint-stage";

pub const RESTORE_MEMORY: &str = "restore-memory";

pub const RESTORE_MACHINE: &str = "restore-machine";

pub const RESTORE_PRIVATE: &str = "restore-private";

pub const RESTORE_VOLUME: &str = "restore-volume";

// The guest memory and machine state files of a Firecracker snapshot, in a
// stage, a checkpoint, or a boot snapshot.
pub const SNAPSHOT_MEMORY: &str = "memory";

pub const SNAPSHOT_MACHINE: &str = "machine";

pub const JAIL_ROOT: &str = "root";

const KVM: &str = "/dev/kvm";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Firecracker {
    pub firecracker: PathBuf,

    // A confined host needs no jailer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jailer: Option<PathBuf>,

    pub guest: Guest,
}

impl Firecracker {
    // Tools bundled with an installed release win over those on PATH.
    pub(crate) fn locate(guest: Guest, mode: RuntimeMode) -> Result<Self> {
        // The device can be there on a host that has no virtualization, and
        // then doesn't open.
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(KVM)
            .map_err(|error| {
                Error::unsupported(format!("this process can't open {KVM}")).with_source(error)
            })?;

        Ok(Self {
            firecracker: executable("firecracker")?,
            jailer: match mode {
                RuntimeMode::Jailed => Some(executable("jailer")?),
                RuntimeMode::Confined => None,
            },
            guest,
        })
    }
}

// The kernel and runtime disk of the host's own guest asset bundle, and those
// of the bundles it had before under the same guest protocol: the only ones
// its Firecracker guests boot, since the runtime disk holds the agent that the
// host talks to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Guest {
    pub own: GuestBundle,

    // Images prepared before an upgrade name these.
    pub earlier: Vec<GuestBundle>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuestBundle {
    pub kernel: ContentDigest,

    pub runtime: ContentDigest,
}

impl Guest {
    pub fn new(own: GuestBundle) -> Self {
        Self {
            own,
            earlier: Vec::new(),
        }
    }

    pub fn check(&self, kernel: &Artifact, runtime: &Artifact) -> Result<()> {
        let trusted = iter::once(&self.own)
            .chain(&self.earlier)
            .any(|bundle| kernel.digest == bundle.kernel && runtime.digest == bundle.runtime);
        if !trusted {
            return Err(Error::conflict(
                "the image was prepared with guest assets this worker never had; prepare it again",
            ));
        }

        Ok(())
    }
}

// A file of the VM root as the VMM opens it, from the root it is shut in, so
// that a snapshot opens the files of the attempt that restores it, jailed or
// confined.
pub fn guest_path(name: &str) -> String {
    format!("/{name}")
}

fn executable(name: &str) -> Result<PathBuf> {
    let path = capsid_host::find_executable(name)
        .ok_or_else(|| Error::not_found(format!("missing {name}; enter the host environment")))?;
    Ok(fs::canonicalize(path)?)
}

pub fn directory(state: &StateRoot, launch: &LaunchSpec<'_>) -> PathBuf {
    match launch.mode {
        RuntimeMode::Jailed => state.jail(launch.attempt).join(JAIL_ROOT),
        RuntimeMode::Confined => state.attempt(launch.attempt).vm(),
    }
}

// Creates the VM root with its boot files and returns it.
pub fn stage(state: &StateRoot, launch: &LaunchSpec<'_>, files: &BootFiles) -> Result<PathBuf> {
    let root = directory(state, launch);
    files::private_directory(&root)?;
    for (artifact, name) in [
        (&files.kernel, KERNEL),
        (&files.runtime, RUNTIME_DISK),
        (&files.application, APPLICATION_DISK),
    ] {
        let target = root.join(name);
        if !target.try_exists()? {
            artifact.install(&target)?;
        }
    }
    Ok(root)
}

// Links the private disk into the VM root and writes the VMM configuration.
pub fn configure(
    launch: &LaunchSpec<'_>,
    files: &BootFiles,
    root: &Path,
    disk: &Path,
) -> Result<()> {
    let private = root.join(PRIVATE_DISK);
    if !private.try_exists()? {
        fs::hard_link(disk, private)?;
    }
    vm_config(launch, files, root)?.write(&root.join(CONFIG))
}

fn vm_config(launch: &LaunchSpec<'_>, files: &BootFiles, root: &Path) -> Result<VmConfig> {
    let boot = boot_config(launch, Platform::Vm)?.kernel_argument()?;
    let resources = &launch.spec.resources;
    let mut vm = VmConfig::new(
        guest_path(KERNEL),
        &boot,
        u64::from(resources.vcpus),
        u64::from(resources.memory_mib),
        guest_path(VSOCK_SOCKET),
    )
    .drive(Drive::root("runtime", guest_path(RUNTIME_DISK)))
    .drive(Drive::read_only(
        "application",
        guest_path(APPLICATION_DISK),
    ))
    .drive(Drive::writable("private", guest_path(PRIVATE_DISK)))
    .tracking_changes(launch.spec.checkpoint.track_changes);
    if launch.network != Network::Isolated {
        vm = vm.with_network();
    }

    if files.volumes.len() != launch.spec.mounts.len() {
        return Err(Error::internal(
            "volume backings do not match the instance mounts",
        ));
    }

    for (index, (mount, backing)) in launch.spec.mounts.iter().zip(&files.volumes).enumerate() {
        let name = volume_disk(index);
        if !fs::symlink_metadata(backing)?.is_file() {
            return Err(Error::internal("volume backing is not a regular file"));
        }

        fs::hard_link(backing, root.join(&name))?;
        let id = format!("volume-{index}");
        vm = vm.drive(Drive::cached(&id, guest_path(&name), mount.read_only));
    }

    // The guest numbers a drive for every dataset it reads.
    let read = launch
        .spec
        .datasets
        .iter()
        .filter(|mount| !mount.writes())
        .count();
    if files.datasets.len() != read {
        return Err(Error::internal(
            "dataset disks do not match the datasets the instance reads",
        ));
    }

    for (index, disk) in files.datasets.iter().enumerate() {
        let name = dataset_disk(index);
        fs::hard_link(disk, root.join(&name))?;
        vm = vm.drive(Drive::read_only(
            &format!("dataset-{index}"),
            guest_path(&name),
        ));
    }
    Ok(vm)
}

// The VMM files a command names, which it sees at the root it is shut in, and
// whether it opens a tap.
#[derive(Debug, Clone, Copy)]
pub struct VmmFiles {
    pub api_socket: bool,

    pub config_file: bool,

    pub tap: bool,
}

impl Firecracker {
    pub fn command(
        &self,
        state: &StateRoot,
        mode: RuntimeMode,
        attempt: AttemptId,
        root: &Path,
        files: VmmFiles,
    ) -> Result<Command> {
        let mut command = match mode {
            RuntimeMode::Confined => {
                let mut devices: Vec<String> = DEVICES.map(str::to_owned).into();
                if files.tap {
                    devices.push(TUN.to_owned());
                }

                if userfault::available(false) {
                    devices.push(USERFAULTFD.to_owned());
                }

                let task = Task::Confine {
                    root: root.to_owned(),
                    devices,
                    program: vec![self.firecracker.clone().into()],
                };
                Invocation::new(state, task).reexec()
            }
            RuntimeMode::Jailed => {
                let jailer = self
                    .jailer
                    .as_ref()
                    .ok_or_else(|| Error::unsupported("this host has no jailer"))?;
                let mut command = Command::new(jailer);
                command
                    .arg("--id")
                    .arg(attempt.to_string())
                    .arg("--exec-file")
                    .arg(&self.firecracker)
                    .arg("--uid")
                    .arg(capsid_host::NOBODY.to_string())
                    .arg("--gid")
                    .arg(capsid_host::NOBODY.to_string())
                    .args(["--cgroup-version", "2", "--parent-cgroup"])
                    .arg(Units::System.slice_cgroup(attempt))
                    .arg("--chroot-base-dir")
                    .arg(state.jails())
                    .arg("--");
                command
            }
        };
        if files.api_socket {
            command.arg("--api-sock").arg(guest_path(API_SOCKET));
        } else {
            command.arg("--no-api");
        }

        if files.config_file {
            command.arg("--config-file").arg(guest_path(CONFIG));
        }
        Ok(command)
    }
}

// The VM root's link to the backing file of the instance's volume `index`.
pub fn volume_disk(index: usize) -> String {
    format!("volume-{index}.ext4")
}

fn dataset_disk(index: usize) -> String {
    format!("dataset-{index}.ext4")
}

pub fn flush(private: &Path, volumes: &[PathBuf]) -> Result<()> {
    // Flush the owned backing file after the VMM has ceased writing. This
    // also makes a completed receipt durable when a new management boot
    // retrieves it without publishing another file.
    sync_backing(private, "private disk backing is not a regular file")?;
    for volume in volumes {
        sync_backing(volume, "volume backing is not a regular file")?;
    }
    Ok(())
}

fn sync_backing(path: &Path, not_regular: &'static str) -> Result<()> {
    let file = File::from(open(
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(Error::internal(not_regular));
    }

    file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests;
