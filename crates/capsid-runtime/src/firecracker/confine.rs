use std::{
    convert::Infallible,
    ffi::{CString, OsString},
    fs::File,
    iter,
    os::unix::ffi::OsStringExt,
    path::Path,
};

use nix::{sched::CloneFlags, unistd::fexecve};
use rustix::{
    mount::{MountFlags, mount, mount_bind},
    thread::{self, CapabilitySet},
};

use crate::{
    Error, Result,
    host::{directory_in, enter_root, enter_user_namespace, file_in, mount_privately},
};

// What every confined VMM opens of the host's `/dev`.
pub(crate) const DEVICES: [&str; 3] = ["kvm", "null", "urandom"];

// A VMM with a network opens its tap through this.
pub(crate) const TUN: &str = "net/tun";

// A VMM whose memory a page server fills creates its userfaultfd through this.
pub(crate) const USERFAULTFD: &str = "userfaultfd";

// Runs `program` shut in `root`, the VM's directory, as the jailer does for a
// jailed VMM: in user and mount namespaces of its own, with only `devices` of
// the host's `/dev`, no capabilities, and no way to gain any.
pub fn confine(root: &Path, devices: &[String], program: &[OsString]) -> Result<Infallible> {
    let (path, arguments) = program
        .split_first()
        .ok_or_else(|| Error::invalid("confine names no program"))?;
    // Opened before the root moves, since the program lives outside it.
    let executable = File::open(path)?;
    let arguments = arguments_of(path, arguments)?;

    enter_user_namespace(CloneFlags::CLONE_NEWNS)?;
    mount_privately()?;
    mount_bind(root, root)?;
    let dev = directory_in(root, "dev")?;
    mount(
        "tmpfs",
        &dev,
        "tmpfs",
        MountFlags::NOSUID | MountFlags::NOEXEC,
        c"mode=0755,size=64k",
    )?;
    for device in devices {
        let target = file_in(root, &format!("dev/{device}"))?;
        mount_bind(Path::new("/dev").join(device), &target)?;
    }

    enter_root(root)?;
    drop_capabilities()?;
    let Err(error) = fexecve(&executable, &arguments, &[] as &[CString]);
    Err(Error::internal("the confined program did not start").with_source(error))
}

fn arguments_of(path: &OsString, arguments: &[OsString]) -> Result<Vec<CString>> {
    iter::once(path)
        .chain(arguments)
        .map(|argument| {
            CString::new(argument.clone().into_vec()).map_err(|error| {
                Error::invalid("a confined program's argument holds NUL").with_source(error)
            })
        })
        .collect()
}

// Root in its own namespace would get every capability back when it runs the
// program; an empty bounding set and `no_new_privs` leave it with none.
fn drop_capabilities() -> Result<()> {
    for capability in CapabilitySet::all().iter() {
        if thread::capability_is_in_bounding_set(capability).unwrap_or(false) {
            thread::remove_capability_from_bounding_set(capability)?;
        }
    }

    thread::clear_ambient_capability_set()?;
    thread::set_no_new_privs(true)?;
    Ok(())
}
