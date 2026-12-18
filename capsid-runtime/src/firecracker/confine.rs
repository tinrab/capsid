use std::{
    convert::Infallible,
    ffi::{CString, OsString},
    fs::File,
    iter,
    os::unix::ffi::OsStringExt,
    path::Path,
};

use nix::{
    mount::{MntFlags, MsFlags, mount, umount2},
    sched::CloneFlags,
    sys::prctl,
    unistd::{chdir, fexecve, pivot_root},
};
use rustix::thread::{self as capabilities, CapabilitySet};

use crate::{
    Error, Result,
    host::{bind, directory_in, enter_user_namespace, file_in},
};

// What every confined VMM opens of the host's `/dev`.
pub const DEVICES: [&str; 3] = ["kvm", "null", "urandom"];

// A VMM with a network opens its tap through this.
pub const TUN: &str = "net/tun";

// A VMM whose memory a page server fills creates its userfaultfd through this.
pub const USERFAULTFD: &str = "userfaultfd";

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
    mount(
        None::<&str>,
        "/",
        None::<&str>,
        MsFlags::MS_REC | MsFlags::MS_PRIVATE,
        None::<&str>,
    )?;
    bind(root, root, false)?;
    let dev = directory_in(root, "dev")?;
    mount(
        Some("tmpfs"),
        &dev,
        Some("tmpfs"),
        MsFlags::MS_NOSUID | MsFlags::MS_NOEXEC,
        Some("mode=0755,size=64k"),
    )?;
    for device in devices {
        let target = file_in(root, &format!("dev/{device}"))?;
        bind(&Path::new("/dev").join(device), &target, false)?;
    }

    chdir(root)?;
    pivot_root(".", ".")?;
    umount2(".", MntFlags::MNT_DETACH)?;
    chdir("/")?;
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
        if capabilities::capability_is_in_bounding_set(capability).unwrap_or(false) {
            capabilities::remove_capability_from_bounding_set(capability)?;
        }
    }

    capabilities::clear_ambient_capability_set()?;
    prctl::set_no_new_privs()?;
    Ok(())
}
