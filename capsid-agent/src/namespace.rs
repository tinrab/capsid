use std::{
    fs::File,
    io,
    os::fd::{AsFd, BorrowedFd},
    sync::OnceLock,
    thread,
};

use capsid_core::thread::JoinExt as _;
use capsid_guest::{Error, Result};
use nix::sched::{CloneFlags, unshare};
use rustix::{
    mount::{MountPropagationFlags, UnmountFlags, mount_change, unmount},
    process::{chdir, pivot_root},
};

use crate::platform;

const OWN_NAMESPACE: &str = "/proc/thread-self/ns/mnt";

static APPLICATION: OnceLock<File> = OnceLock::new();

// The mount namespace that a VM's programs run in. A container's agent is in
// it already.
pub(crate) fn application() -> Option<BorrowedFd<'static>> {
    APPLICATION.get().map(AsFd::as_fd)
}

// Makes the namespace, whose root is the application's. A chroot would hide
// the rest as well, but the kernel refuses user namespaces inside one. What
// the agent mounts below the application's root later arrives there too, with
// the flags it has at that moment; a remount doesn't.
pub(crate) fn create() -> Result<()> {
    mount_change(
        platform::application_root(),
        MountPropagationFlags::SHARED | MountPropagationFlags::REC,
    )?;
    let namespace = thread::Builder::new()
        .name("application-root".into())
        .spawn(enter_new)?
        .join_named("the thread that makes the application's namespace")??;
    if APPLICATION.set(namespace).is_err() {
        return Err(Error::internal(
            "the application's namespace was already made",
        ));
    }
    Ok(())
}

// The thread that calls this must end: it no longer sees the agent's files.
fn enter_new() -> Result<File> {
    unshare(CloneFlags::CLONE_NEWNS).map_err(io::Error::from)?;
    let namespace = File::open(OWN_NAMESPACE)?;
    chdir(platform::application_root())?;
    pivot_root(".", ".")?;
    // Letting go of the old root must not unmount it for the agent.
    mount_change(
        ".",
        MountPropagationFlags::DOWNSTREAM | MountPropagationFlags::REC,
    )?;
    unmount(".", UnmountFlags::DETACH)?;
    Ok(namespace)
}
