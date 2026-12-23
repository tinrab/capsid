use std::{
    convert::Infallible,
    ffi::{CStr, CString},
    fs::{self, File},
    io,
    os::unix::{fs::symlink, process::CommandExt},
    path::{Component, Path, PathBuf},
    process::{Command, ExitStatus},
};

use capsid_core::{IgnoreNotFound, files};
use capsid_host::StateRoot;
pub use capsid_image::remove_root;
use capsid_image::{ImageLimits, Owners, VerifiedImage, apply_layer, unpack_transport};
use capsid_model::InstanceId;
use capsid_protocol::{
    ContentDigest,
    boot::{
        BOOT_FILE, CONTAINER_AGENT, CONTAINER_CHANNEL, CONTAINER_DATA, Platform, RUN_DIRECTORY,
        RUN_OPTIONS,
    },
};
use nix::sched::{CloneFlags, unshare};
use rustix::{
    mount::{
        MountFlags, MountPropagationFlags, UnmountFlags, mount, mount_bind, mount_bind_recursive,
        mount_change, unmount,
    },
    process::{Signal, chdir, chroot, getgid, getuid, pivot_root, set_parent_process_death_signal},
    system::sethostname,
};
use serde::{Deserialize, Serialize};

use crate::{Error, LaunchSpec, Result, boot_config, reset_channel};

const RESOLVER: &str = "/etc/resolv.conf";

const LAYOUT: &str = "layout";

const ROOT: &str = "root";

const DEVICES: [&str; 6] = ["null", "zero", "full", "random", "urandom", "tty"];

const USER_NAMESPACE_SYSCTLS: [(&str, &str); 2] = [
    ("/proc/sys/kernel/unprivileged_userns_clone", "1"),
    (
        "/proc/sys/kernel/apparmor_restrict_unprivileged_userns",
        "0",
    ),
];

const MAX_USER_NAMESPACES: &str = "/proc/sys/user/max_user_namespaces";

// The host runtime's settings: the guest agent that runs as the instance's
// first process.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Host {
    pub agent: PathBuf,
}

impl Host {
    // Whether this host lets an unprivileged process create the user
    // namespace the runtime needs, and why not.
    pub fn probe() -> Result<()> {
        for (path, wanted) in USER_NAMESPACE_SYSCTLS {
            if let Some(value) = fs::read_to_string(path).ignore_not_found()?
                && value.trim() != wanted
            {
                return Err(Error::unsupported(format!(
                    "unprivileged user namespaces are off: {path} is {}",
                    value.trim()
                )));
            }
        }

        if fs::read_to_string(MAX_USER_NAMESPACES)?.trim() == "0" {
            return Err(Error::unsupported(format!(
                "unprivileged user namespaces are off: {MAX_USER_NAMESPACES} is 0"
            )));
        }
        Ok(())
    }
}

// What the namespace of one host-runtime attempt is made of.
pub struct Sandbox {
    pub root: PathBuf,

    pub channel: PathBuf,

    pub data: PathBuf,

    pub agent: PathBuf,

    pub hostname: String,
}

impl Sandbox {
    pub fn of(state: &StateRoot, instance: InstanceId, hostname: &str, host: &Host) -> Self {
        let directory = state.instance(instance);
        Self {
            root: directory.host_root(),
            channel: directory.channel(),
            data: directory.host_data(),
            agent: host.agent.clone(),
            hostname: hostname.to_owned(),
        }
    }
}

// Writes the agent's boot file. The root itself is unpacked beforehand.
pub fn prepare(state: &StateRoot, launch: &LaunchSpec<'_>) -> Result<()> {
    let channel = reset_channel(state, launch.instance)?;
    files::private_directory(&state.instance(launch.instance).host_data())?;
    capsid_host::atomic_json(
        &channel.join(BOOT_FILE),
        &boot_config(launch, Platform::Host)?,
    )?;
    Ok(())
}

// Unpacks the image in `archive` into `staging/root`. It runs in a process of
// its own that chroots into the new root before it writes a single layer, so
// nothing in the image reaches outside it. Keeping the files' owners takes
// root; otherwise the process enters a user namespace first.
pub fn unpack(
    archive: &Path,
    manifest: &ContentDigest,
    staging: &Path,
    owners: Owners,
) -> Result<()> {
    if owners == Owners::Dropped {
        enter_user_namespace(CloneFlags::CLONE_NEWNS)?;
    }

    let limits = ImageLimits::DIRECTORY;
    let layout = staging.join(LAYOUT);
    unpack_transport(File::open(archive)?, &layout, &limits)?;
    let image = VerifiedImage::load(&layout, None, &limits)?;
    if image.manifest != *manifest {
        return Err(Error::conflict(
            "the image archive selects another manifest than the prepared image",
        ));
    }

    let layers = image.layers(&layout, &limits)?;
    let root = staging.join(ROOT);
    fs::create_dir(&root)?;
    chroot(&root)?;
    chdir("/")?;
    for layer in layers {
        apply_layer(layer, Path::new("/"), owners)?;
    }
    Ok(())
}

// Where `unpack` leaves the root inside its staging directory.
pub fn unpacked(staging: &Path) -> PathBuf {
    staging.join(ROOT)
}

// Creates the attempt's user, mount, PID, UTS, and IPC namespaces, runs
// `init` as their first process, and returns how it ended. The kernel ends
// every process in the namespace when its first process exits, and this
// process and `init` both die with their parent.
pub fn launch(mut init: Command) -> Result<ExitStatus> {
    set_parent_process_death_signal(Some(Signal::KILL))?;
    enter_user_namespace(
        CloneFlags::CLONE_NEWNS
            | CloneFlags::CLONE_NEWPID
            | CloneFlags::CLONE_NEWUTS
            | CloneFlags::CLONE_NEWIPC,
    )?;
    Ok(init.status()?)
}

// Runs as the namespace's first process: builds the instance's view of the
// filesystem around its root, moves into it, and becomes the guest agent.
pub fn init(sandbox: &Sandbox) -> Result<Infallible> {
    set_parent_process_death_signal(Some(Signal::KILL))?;
    let root = &sandbox.root;
    let resolver = fs::read(RESOLVER).ok();
    mount_privately()?;
    mount_bind_recursive(root, root)?;
    let quiet = MountFlags::NOSUID | MountFlags::NODEV | MountFlags::NOEXEC;
    mount(
        "proc",
        directory_in(root, "proc")?,
        "proc",
        quiet,
        None::<&CStr>,
    )?;
    mount_bind_recursive("/sys", directory_in(root, "sys")?)?;
    mount_devices(root)?;
    let options = CString::new(RUN_OPTIONS).map_err(io::Error::from)?;
    mount(
        "tmpfs",
        directory_in(root, RUN_DIRECTORY)?,
        "tmpfs",
        quiet,
        options.as_c_str(),
    )?;
    mount_bind(&sandbox.channel, directory_in(root, CONTAINER_CHANNEL)?)?;
    mount_bind(&sandbox.data, directory_in(root, CONTAINER_DATA)?)?;
    mount_bind(&sandbox.agent, file_in(root, CONTAINER_AGENT)?)?;
    sethostname(sandbox.hostname.as_bytes())?;

    enter_root(root)?;
    if let Some(resolver) = resolver {
        write_resolver(&resolver)?;
    }

    let error = Command::new(CONTAINER_AGENT)
        .env_clear()
        .current_dir("/")
        .exec();
    Err(Error::internal("the guest agent did not start").with_source(error))
}

pub(crate) fn enter_user_namespace(flags: CloneFlags) -> Result<()> {
    let (uid, gid) = (getuid().as_raw(), getgid().as_raw());
    unshare(CloneFlags::CLONE_NEWUSER | flags)?;
    // An unprivileged process may map only itself, and only after it gives
    // up `setgroups` in the namespace.
    fs::write("/proc/self/setgroups", "deny")?;
    fs::write("/proc/self/uid_map", format!("0 {uid} 1"))?;
    fs::write("/proc/self/gid_map", format!("0 {gid} 1"))?;
    Ok(())
}

// Keeps this process's mounts out of the namespace it came from.
pub(crate) fn mount_privately() -> Result<()> {
    mount_change(
        "/",
        MountPropagationFlags::REC | MountPropagationFlags::PRIVATE,
    )?;
    Ok(())
}

// Makes `root`, which is a mount point, the root of this process's mount
// namespace, and lets go of the old one.
pub(crate) fn enter_root(root: &Path) -> Result<()> {
    chdir(root)?;
    pivot_root(".", ".")?;
    unmount(".", UnmountFlags::DETACH)?;
    chdir("/")?;
    Ok(())
}

fn mount_devices(root: &Path) -> Result<()> {
    let devices = directory_in(root, "dev")?;
    mount(
        "tmpfs",
        &devices,
        "tmpfs",
        MountFlags::NOSUID,
        c"mode=0755,size=64k",
    )?;
    for name in DEVICES {
        File::create(devices.join(name))?;
        mount_bind(Path::new("/dev").join(name), devices.join(name))?;
    }

    let terminals = devices.join("pts");
    fs::create_dir(&terminals)?;
    mount(
        "devpts",
        &terminals,
        "devpts",
        MountFlags::NOSUID | MountFlags::NOEXEC,
        c"newinstance,ptmxmode=0666,mode=0620",
    )?;
    symlink("pts/ptmx", devices.join("ptmx"))?;
    let shared = devices.join("shm");
    fs::create_dir(&shared)?;
    mount(
        "tmpfs",
        &shared,
        "tmpfs",
        MountFlags::NOSUID | MountFlags::NODEV,
        c"mode=1777",
    )?;
    symlink("/proc/self/fd", devices.join("fd"))?;
    for (index, name) in ["stdin", "stdout", "stderr"].into_iter().enumerate() {
        symlink(format!("/proc/self/fd/{index}"), devices.join(name))?;
    }
    Ok(())
}

// A directory at `relative` under `root` to mount on. The root belongs to the
// instance, which may have put a link where a mount point goes; a link is
// replaced, so a mount never lands outside the root.
pub(crate) fn directory_in(root: &Path, relative: &str) -> Result<PathBuf> {
    let mut path = root.to_owned();
    for component in Path::new(relative).components() {
        let Component::Normal(part) = component else {
            continue;
        };
        path.push(part);
        match fs::symlink_metadata(&path).ignore_not_found()? {
            Some(metadata) if metadata.is_dir() => {}
            Some(_) => {
                fs::remove_file(&path)?;
                fs::create_dir(&path)?;
            }
            None => fs::create_dir(&path)?,
        }
    }
    Ok(path)
}

// An empty file at `relative` under `root` to bind a file onto.
pub(crate) fn file_in(root: &Path, relative: &str) -> Result<PathBuf> {
    let path = Path::new(relative);
    let parent = path
        .parent()
        .and_then(Path::to_str)
        .ok_or_else(|| Error::internal("a mount point file has no parent"))?;
    let file = directory_in(root, parent)?.join(
        path.file_name()
            .ok_or_else(|| Error::internal("a mount point file has no name"))?,
    );
    match fs::symlink_metadata(&file).ignore_not_found()? {
        Some(metadata) if metadata.is_file() => {}
        Some(_) => {
            remove_root(&file)?;
            File::create(&file)?;
        }
        None => {
            File::create(&file)?;
        }
    }
    Ok(file)
}

// The instance resolves names as the host does, since it shares the host's
// network. Runs after the move into the root, where `/etc` is the image's.
fn write_resolver(contents: &[u8]) -> Result<()> {
    let path = Path::new(RESOLVER);
    fs::create_dir_all("/etc")?;
    match fs::symlink_metadata(path).ignore_not_found()? {
        Some(metadata) if metadata.is_dir() => fs::remove_dir_all(path)?,
        Some(_) => fs::remove_file(path)?,
        None => {}
    }

    fs::write(path, contents)?;
    Ok(())
}

#[cfg(test)]
mod tests;
