use std::{
    ffi::CString,
    fs::{self, File},
    os::{fd::AsRawFd, unix::fs::MetadataExt},
    path::{Path, PathBuf},
};

use capsid_core::units::MIB;
use capsid_host::{Namespace, StateRoot, systemd::Units};
use capsid_model::{AttemptId, ProcessIdentity, RuntimeMode};
use capsid_task::{Invocation, Placement, Task, spawn_helper};
use rustix::{
    fs::{FallocateFlags, fallocate, fchown},
    mount::{MountFlags, UnmountFlags, mount, unmount},
    process::{Gid, Uid},
};

use crate::{
    Error, Result,
    firecracker::{CHECKPOINT_STAGE, SNAPSHOT_MEMORY, guest_path},
};

// Room for the machine state beside the guest's memory.
const MACHINE_BYTES: u64 = 64 * MIB;

// Memory of the host that a VMM sees as its checkpoint stage, so a snapshot
// doesn't wait for the disk. It goes with its files and the stage's directory.
#[derive(Debug)]
pub struct LentMemory {
    directory: File,
}

impl LentMemory {
    // Mounts it over the empty stage of `vmm`, for a guest with `bytes` of
    // memory. The memory counts for no attempt: the VMM's unit holds little more
    // than its guest.
    pub fn create(
        state: &StateRoot,
        mode: RuntimeMode,
        attempt: AttemptId,
        vmm: ProcessIdentity,
        bytes: u64,
    ) -> Result<Self> {
        let stage = format!("/proc/{}/root{}", vmm.pid, guest_path(CHECKPOINT_STAGE));
        let units = Units::find(mode)?;
        spawn_helper(
            &capsid_task::executable()?,
            &Invocation::new(state, Task::LendMemory { owner: vmm, bytes }),
            Placement::Beside {
                units: &units,
                attempt,
            },
        )?;
        Ok(Self {
            directory: File::open(stage)?,
        })
    }

    // Where this process finds the files, also once the VMM is gone.
    pub fn path(&self) -> PathBuf {
        PathBuf::from(format!("/proc/self/fd/{}", self.directory.as_raw_fd()))
    }
}

// The helper's side: runs in the namespaces of the VMM `vmm`, whose mounts no
// other process can reach.
pub fn lend_memory(vmm: &ProcessIdentity, bytes: u64) -> Result<()> {
    capsid_host::join_namespaces(vmm, &[Namespace::User, Namespace::Mount])?;
    let stage = PathBuf::from(guest_path(CHECKPOINT_STAGE));
    let owner = fs::metadata(&stage)?;
    let options = format!(
        "mode=0700,uid={},gid={},size={}",
        owner.uid(),
        owner.gid(),
        bytes.saturating_add(MACHINE_BYTES)
    );
    let options = CString::new(options)
        .map_err(|error| Error::invalid("the options of a mount hold NUL").with_source(error))?;
    mount(
        "tmpfs",
        &stage,
        "tmpfs",
        MountFlags::NOSUID | MountFlags::NODEV | MountFlags::NOEXEC,
        &*options,
    )?;
    // Without the memory the stage stays on the disk, where the VMM and its
    // supervisor both find it.
    allocate(&stage.join(SNAPSHOT_MEMORY), &owner, bytes).inspect_err(|_| {
        let _ = unmount(&stage, UnmountFlags::DETACH);
    })
}

// Memory belongs to the unit that touches it first, so all of it is taken here.
// The VMM writes into a file of the right size as it is.
fn allocate(path: &Path, owner: &fs::Metadata, bytes: u64) -> Result<()> {
    let memory = capsid_host::create_private(path)?;
    fallocate(&memory, FallocateFlags::empty(), 0, bytes)?;
    fchown(
        &memory,
        Some(Uid::from_raw(owner.uid())),
        Some(Gid::from_raw(owner.gid())),
    )?;
    Ok(())
}
