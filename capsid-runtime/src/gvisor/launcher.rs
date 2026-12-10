use std::{
    convert::Infallible,
    ffi::OsString,
    fs,
    io::{self, Stdin},
    os::unix::{ffi::OsStringExt, fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::Duration,
};

use capsid_core::{ErrorReport as _, IgnoreNotFound, files, poll_until};
use capsid_protocol::boot::Network;
use nix::{
    mount::{MntFlags, MsFlags, mount, umount2},
    sched::{CloneFlags, unshare},
    sys::{prctl, signal::Signal},
    unistd::Uid,
};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::{Errno, read},
};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    gvisor::{CONTAINER, Sandbox, Writable},
    host::{enter_user_namespace, remove_root},
};

const EXIT_POLL: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 50_000_000,
};

const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

const RELEASE_POLL: Duration = Duration::from_millis(20);

const BLOCK_DEVICES: &str = "/sys/block";

// What the supervisor writes to the lifeline to have the sandbox saved.
pub(crate) const SAVE_REQUEST: [u8; 1] = *b"S";

// What a sandbox keeps in its store.
const KEPT: [&str; 2] = ["upper", "data"];

// Creates the attempt's namespaces, waits for the supervisor to connect the
// network, mounts the sandbox's files, and runs `init` in them. `lifeline` is a
// pipe from the supervisor: its start token starts the sandbox, and its end,
// also when the supervisor dies, stops it. In between, the supervisor can ask for
// the sandbox to be saved, which `saver` does. The launcher stays outside the
// sandbox so that it can unmount the disks before it exits; another attempt may
// mount them as soon as it did.
//
// `ended` runs after the sandbox while its files are still mounted.
pub fn launch(
    sandbox: &Sandbox,
    mut init: Command,
    saver: impl Fn() -> Command,
    mut lifeline: Stdin,
    ended: impl FnOnce(),
) -> Result<ExitStatus> {
    let namespaces = CloneFlags::CLONE_NEWNS | CloneFlags::CLONE_NEWNET;
    if Uid::effective().is_root() {
        unshare(namespaces)?;
    } else {
        enter_user_namespace(namespaces)?;
    }

    if !capsid_host::receive_start_token(&mut lifeline)? {
        return Err(Error::internal("the supervisor did not start the sandbox"));
    }

    mount(
        None::<&str>,
        "/",
        None::<&str>,
        MsFlags::MS_REC | MsFlags::MS_PRIVATE,
        None::<&str>,
    )?;
    let mut mounted = Mounted::default();
    let result = restore_files(sandbox)
        .and_then(|()| mounted.assemble(sandbox))
        .and_then(|()| {
            // The next child becomes the first process of the new PID namespace,
            // so this comes after the mount commands.
            unshare(
                CloneFlags::CLONE_NEWPID | CloneFlags::CLONE_NEWIPC | CloneFlags::CLONE_NEWUTS,
            )?;
            let child = init.stdin(Stdio::null()).spawn()?;
            wait(child, &lifeline, || keep(sandbox, saver()))
        });
    if result.is_ok() {
        ended();
    }

    let released = mounted.release();
    let status = result?;
    released?;
    Ok(status)
}

// The kernel ends every process of the PID namespace with its first process.
fn wait(mut child: Child, lifeline: &Stdin, save: impl Fn() -> Result<()>) -> Result<ExitStatus> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }

        match poll(
            &mut [PollFd::new(lifeline, PollFlags::IN)],
            Some(&EXIT_POLL),
        ) {
            Ok(0) | Err(Errno::INTR) => {}
            Ok(_) => {
                let mut request = [0];
                if read(lifeline, &mut request).map_err(io::Error::from)? == 1
                    && request == SAVE_REQUEST
                {
                    save()?;
                    continue;
                }

                child.kill()?;
                return Ok(child.wait()?);
            }
            Err(error) => return Err(io::Error::from(error).into()),
        }
    }
}

// How a save went, which the launcher writes for the supervisor.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Saved {
    pub error: Option<String>,

    // Of the state and the files.
    pub bytes: u64,
}

// Saves the sandbox, which goes on afterwards. Its processes are stopped, so its
// files stay as they are until the agent lets them go on.
fn keep(sandbox: &Sandbox, mut saver: Command) -> Result<()> {
    let result = (|| {
        let saved = sandbox.saved();
        remove_root(&saved)?;
        files::private_directory(&saved)?;
        run(saver.stdin(Stdio::null()), "saving the sandbox")?;
        if let Writable::Directory(directory) = &sandbox.writable {
            copy_files(directory, &saved)?;
        }
        Ok::<_, Error>(size(&saved)?)
    })();
    let saved = match result {
        Ok(bytes) => Saved { error: None, bytes },
        Err(error) => Saved {
            error: Some(error.report().to_string()),
            bytes: 0,
        },
    };
    Ok(capsid_host::atomic_json(&sandbox.save_result(), &saved)?)
}

fn size(directory: &Path) -> io::Result<u64> {
    let mut bytes: u64 = 0;
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let metadata = entry.metadata()?;
        bytes = bytes.saturating_add(if metadata.is_dir() {
            size(&entry.path())?
        } else {
            metadata.len()
        });
    }
    Ok(bytes)
}

// Gives a sandbox the files of the one that its state was saved from. A private
// disk was copied with them already.
fn restore_files(sandbox: &Sandbox) -> Result<()> {
    if let Writable::Directory(directory) = &sandbox.writable
        && sandbox.restored().try_exists()?
        && !sandbox.upper().try_exists()?
    {
        copy_files(&sandbox.restored(), directory)?;
    }
    Ok(())
}

// `cp` keeps the overlay's marks and shares blocks where the file system can.
fn copy_files(from: &Path, to: &Path) -> Result<()> {
    let mut copy = Command::new("cp");
    copy.args(["-a", "--reflink=auto", "--"])
        .args(KEPT.map(|name| from.join(name)))
        .arg(to)
        .stdin(Stdio::null());
    run(&mut copy, "copying the sandbox's files")
}

fn run(command: &mut Command, what: &str) -> Result<()> {
    let output = command.output()?;
    if !output.status.success() {
        return Err(Error::internal(format!(
            "{what} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    Ok(())
}

// Runs as the first process of the sandbox's PID namespace and becomes `runsc`.
pub fn init(sandbox: &Sandbox) -> Result<Infallible> {
    let restored = sandbox.restored();
    let command = if restored.try_exists()? {
        vec![
            "restore".into(),
            path_flag("--image-path=", &restored),
            path_flag("--bundle=", &sandbox.bundle()),
            CONTAINER.into(),
        ]
    } else {
        vec![
            "run".into(),
            path_flag("--bundle=", &sandbox.bundle()),
            CONTAINER.into(),
        ]
    };
    become_runsc(sandbox, command)
}

// Runs as another process of that namespace.
pub fn save(sandbox: &Sandbox) -> Result<Infallible> {
    let command = vec![
        "checkpoint".into(),
        "--leave-running".into(),
        path_flag("--image-path=", &sandbox.saved()),
        CONTAINER.into(),
    ];
    become_runsc(sandbox, command)
}

fn become_runsc(sandbox: &Sandbox, command: Vec<OsString>) -> Result<Infallible> {
    prctl::set_pdeathsig(Signal::SIGKILL)?;
    // `runsc` finds its own children in /proc, by their IDs in this namespace.
    unshare(CloneFlags::CLONE_NEWNS)?;
    mount(
        Some("proc"),
        "/proc",
        Some("proc"),
        MsFlags::MS_NOSUID | MsFlags::MS_NODEV | MsFlags::MS_NOEXEC,
        None::<&str>,
    )?;
    let error = Command::new(&sandbox.runsc)
        .args(arguments(sandbox))
        .args(command)
        .env_clear()
        .current_dir("/")
        .exec();
    Err(Error::internal("runsc did not start").with_source(error))
}

fn path_flag(flag: &str, path: &Path) -> OsString {
    let mut argument = OsString::from(flag);
    argument.push(path);
    argument
}

// The flags before the command, which have to be the same for each.
pub(crate) fn arguments(sandbox: &Sandbox) -> Vec<OsString> {
    let mut arguments = vec![
        path_flag("--root=", &sandbox.runsc_state()),
        match sandbox.network {
            Network::Isolated => "--network=none",
            Network::Egress | Network::Private => "--network=sandbox",
        }
        .into(),
        // The agent and the host reach each other through sockets in the
        // channel directory.
        "--host-uds=all".into(),
        // Changes go through to the writable layer, which outlives the sandbox.
        "--overlay2=none".into(),
        // The attempt's unit already limits every process of the sandbox.
        "--ignore-cgroups".into(),
    ];
    if let Some(gpus) = &sandbox.gpus {
        arguments.push("--nvproxy".into());
        arguments.push(format!("--nvproxy-driver-version={}", gpus.abi).into());
    }

    arguments
}

#[derive(Default)]
struct Mounted {
    targets: Vec<PathBuf>,
    disks: Vec<PathBuf>,
}

impl Mounted {
    fn assemble(&mut self, sandbox: &Sandbox) -> Result<()> {
        if let Writable::Disk(disk) = &sandbox.writable {
            self.disk(disk, &sandbox.store(), false)?;
        }

        for directory in [sandbox.upper(), sandbox.work(), sandbox.data()] {
            layer_directory(&directory)?;
        }

        for (index, dataset) in sandbox.datasets.iter().enumerate() {
            if dataset.source.is_none() {
                layer_directory(&sandbox.written_dataset(index))?;
            }
        }

        for (index, volume) in sandbox.volumes.iter().enumerate() {
            self.disk(&volume.backing, &sandbox.volume(index), volume.read_only)?;
        }

        // `userxattr` works without privilege and keeps the overlay's marks
        // where the agent can read them for a commit. Redirects and metacopy
        // stay off, so every changed file is whole in the upper directory.
        let mut options = b"userxattr".to_vec();
        for (name, directory) in [
            ("lowerdir", &sandbox.image),
            ("upperdir", &sandbox.upper()),
            ("workdir", &sandbox.work()),
        ] {
            options.extend_from_slice(format!(",{name}=").as_bytes());
            options.extend_from_slice(&escaped(directory)?);
        }

        let root = sandbox.root();
        mount(
            Some("overlay"),
            &root,
            Some("overlay"),
            MsFlags::MS_NODEV,
            Some(OsString::from_vec(options).as_os_str()),
        )?;
        self.targets.push(root);
        Ok(())
    }

    // `mount` sets up a loop device that the kernel frees with the mount, and
    // reuses the device when the file still has one.
    fn disk(&mut self, backing: &Path, target: &Path, read_only: bool) -> Result<()> {
        let access = if read_only { "ro" } else { "rw" };
        let output = Command::new("mount")
            .args(["-t", "ext4", "-o"])
            .arg(format!("loop,nosuid,nodev,errors=remount-ro,{access}"))
            .arg(backing)
            .arg(target)
            .stdin(Stdio::null())
            .output()?;
        if !output.status.success() {
            return Err(Error::internal(format!(
                "mounting a sandbox disk failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            )));
        }

        self.targets.push(target.to_owned());
        self.disks.push(backing.to_owned());
        Ok(())
    }

    fn release(self) -> Result<()> {
        for target in self.targets.iter().rev() {
            umount2(target, MntFlags::empty())?;
        }

        // The sandbox's processes had their own copies of these mounts, which
        // the kernel drops a moment after the last of them exits.
        poll_until(RELEASE_TIMEOUT, RELEASE_POLL, || {
            Ok::<_, Error>((!attached(&self.disks)?).then_some(()))
        })?
        .ok_or_else(|| Error::timed_out("a sandbox disk is still mounted"))
    }
}

// The upper directory gives the sandbox's `/` its mode, which every user of
// the sandbox must be able to search.
fn layer_directory(path: &Path) -> Result<()> {
    if !path.try_exists()? {
        fs::create_dir(path)?;
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    }
    Ok(())
}

fn attached(disks: &[PathBuf]) -> Result<bool> {
    if disks.is_empty() {
        return Ok(false);
    }

    for device in fs::read_dir(BLOCK_DEVICES)? {
        let backing = device?.path().join("loop/backing_file");
        if let Some(backing) = fs::read_to_string(backing).ignore_not_found()?
            && disks
                .iter()
                .any(|disk| disk == Path::new(backing.trim_end()))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

// Overlay options end at a comma, and lower directories at a colon.
fn escaped(path: &Path) -> Result<Vec<u8>> {
    let bytes = path.as_os_str().to_owned().into_vec();
    if bytes.iter().any(|byte| matches!(byte, b',' | b':' | b'\\')) {
        return Err(Error::unsupported(
            "the gvisor runtime needs a state directory without commas, colons, or backslashes in its path",
        ));
    }
    Ok(bytes)
}
