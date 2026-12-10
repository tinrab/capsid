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

use capsid_core::{IgnoreNotFound, poll_until};
use capsid_protocol::boot::Network;
use nix::{
    mount::{MntFlags, MsFlags, mount, umount2},
    sched::{CloneFlags, unshare},
    sys::{prctl, signal::Signal},
    unistd::Uid,
};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::Errno,
};

use crate::{
    Error, Result,
    gvisor::{CONTAINER, Sandbox, Writable},
    host::enter_user_namespace,
};

const EXIT_POLL: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 50_000_000,
};

const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

const RELEASE_POLL: Duration = Duration::from_millis(20);

const BLOCK_DEVICES: &str = "/sys/block";

// Creates the attempt's namespaces, waits for the supervisor to connect the
// network, mounts the sandbox's files, and runs `init` in them. `lifeline` is a
// pipe from the supervisor: its start token starts the sandbox, and its end,
// also when the supervisor dies, stops it. The launcher stays outside the
// sandbox so that it can unmount the disks before it exits; another attempt may
// mount them as soon as it did.
//
// `ended` runs after the sandbox while its files are still mounted.
pub fn launch(
    sandbox: &Sandbox,
    mut init: Command,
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
    let result = mounted.assemble(sandbox).and_then(|()| {
        // The next child becomes the first process of the new PID namespace,
        // so this comes after the mount commands.
        unshare(CloneFlags::CLONE_NEWPID | CloneFlags::CLONE_NEWIPC | CloneFlags::CLONE_NEWUTS)?;
        wait(init.stdin(Stdio::null()).spawn()?, &lifeline)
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
fn wait(mut child: Child, lifeline: &Stdin) -> Result<ExitStatus> {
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
                child.kill()?;
                return Ok(child.wait()?);
            }
            Err(error) => return Err(io::Error::from(error).into()),
        }
    }
}

// Runs as the first process of the sandbox's PID namespace and becomes `runsc`.
pub fn init(sandbox: &Sandbox) -> Result<Infallible> {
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
        .env_clear()
        .current_dir("/")
        .exec();
    Err(Error::internal("runsc did not start").with_source(error))
}

pub(crate) fn arguments(sandbox: &Sandbox) -> Vec<OsString> {
    let path = |flag: &str, path: &Path| {
        let mut argument = OsString::from(flag);
        argument.push(path);
        argument
    };
    let mut arguments = vec![
        path("--root=", &sandbox.runsc_state()),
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

    arguments.extend([
        "run".into(),
        path("--bundle=", &sandbox.bundle()),
        CONTAINER.into(),
    ]);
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
            .arg(format!("loop,nosuid,nodev,{access}"))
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
