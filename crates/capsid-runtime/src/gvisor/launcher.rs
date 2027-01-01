use std::{
    convert::Infallible,
    ffi::{CStr, CString, OsString},
    fs::{self, File},
    io::{self, Stdin},
    os::unix::{ffi::OsStringExt, fs::PermissionsExt, process::CommandExt},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    time::{Duration, Instant},
};

use capsid_core::{
    ErrorReport, IgnoreNotFound, diagnostic,
    files::{self, FilesystemUse},
    poll_until,
};
use capsid_model::{RequestId, time::UnixMillis, volume::Usage};
use capsid_protocol::{boot::Network, reason};
use nix::sched::{CloneFlags, unshare};
use rustix::{
    event::{PollFd, PollFlags, Timespec, poll},
    io::{Errno, read},
    mount::{MountFlags, UnmountFlags, mount, unmount},
    process::{Signal, geteuid, set_parent_process_death_signal},
};
use serde::{Deserialize, Serialize};

use crate::{
    Error, Result,
    gvisor::{CONTAINER, Sandbox, Writable},
    host::{enter_user_namespace, mount_privately},
};

const EXIT_POLL_INTERVAL: Timespec = Timespec {
    tv_sec: 0,
    tv_nsec: 50_000_000,
};

const RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

const RELEASE_POLL_INTERVAL: Duration = Duration::from_millis(20);

const MEASURE_INTERVAL: Duration = Duration::from_secs(30);

const BLOCK_DEVICES: &str = "/sys/block";

// What the supervisor writes to the lifeline to have the sandbox saved, after
// which its disks stand still, and to have them go on.
pub(crate) const SAVE_REQUEST: [u8; 1] = *b"S";

pub(crate) const THAW_REQUEST: [u8; 1] = *b"T";

// Asks the launcher, in a file, to let a volume of its sandbox stand still while
// the worker reads it, until the file goes or for as long as `most_ms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StillRequest {
    pub id: RequestId,

    // Its place among the sandbox's volumes.
    pub volume: usize,

    pub most_ms: u64,
}

// The launcher's answer, which is there for as long as the volume stands still.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StillResult {
    pub id: RequestId,

    pub error: Option<String>,
}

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
    if geteuid().is_root() {
        unshare(namespaces)?;
    } else {
        enter_user_namespace(namespaces)?;
    }

    if !capsid_host::receive_start_token(&mut lifeline)? {
        return Err(Error::internal("the supervisor did not start the sandbox"));
    }

    mount_privately()?;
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
            wait(child, &lifeline, sandbox, &mut mounted, |mounted| {
                save_and_report(sandbox, saver(), mounted)
            })
        });
    let thawed = mounted.end_still(sandbox).and_then(|()| mounted.thaw());
    if result.is_ok() && thawed.is_ok() {
        ended();
    }

    let released = mounted.release();
    let status = result?;
    thawed?;
    released?;
    Ok(status)
}

// The kernel ends every process of the PID namespace with its first process.
fn wait(
    mut child: Child,
    lifeline: &Stdin,
    sandbox: &Sandbox,
    mounted: &mut Mounted,
    save: impl Fn(&mut Mounted) -> Result<()>,
) -> Result<ExitStatus> {
    loop {
        if let Some(status) = child.try_wait()? {
            return Ok(status);
        }

        mounted.answer_still(sandbox)?;
        // The sandbox runs on without a measurement, such as on a full disk.
        if let Err(error) = mounted.measure(sandbox) {
            diagnostic::warning!("measuring the volumes of a sandbox: {}", error.report());
        }

        match poll(
            &mut [PollFd::new(lifeline, PollFlags::IN)],
            Some(&EXIT_POLL_INTERVAL),
        ) {
            Ok(0) | Err(Errno::INTR) => {}
            Ok(_) => {
                let mut request = [0];
                read(lifeline, &mut request)?;
                match request {
                    SAVE_REQUEST => {
                        mounted.end_still(sandbox)?;
                        save(mounted)?;
                    }
                    THAW_REQUEST => mounted.thaw()?,
                    _ => {
                        // A process that writes to a disk that stands still
                        // doesn't end.
                        mounted.end_still(sandbox)?;
                        mounted.thaw()?;
                        child.kill()?;
                        return Ok(child.wait()?);
                    }
                }
            }
            Err(error) => return Err(error.into()),
        }
    }
}

// How a save went, which the launcher writes for the supervisor.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveResult {
    pub error: Option<String>,

    // Of the state and the files.
    pub bytes: u64,
}

// Saves the sandbox, which goes on afterwards, and writes how that went.
fn save_and_report(sandbox: &Sandbox, saver: Command, mounted: &mut Mounted) -> Result<()> {
    let saved = match save_sandbox(sandbox, saver, mounted) {
        Ok(bytes) => SaveResult { error: None, bytes },
        Err(error) => SaveResult {
            error: Some(reason::of(&error)),
            bytes: 0,
        },
    };
    Ok(capsid_host::atomic_json(&sandbox.save_result(), &saved)?)
}

// The sandbox's processes are stopped, so its files stay as they are until the
// agent lets them go on. The supervisor copies its disks, which hold still.
fn save_sandbox(sandbox: &Sandbox, mut saver: Command, mounted: &mut Mounted) -> Result<u64> {
    let saved = sandbox.saved();
    run(saver.stdin(Stdio::null()), "saving the sandbox")?;
    if let Writable::Directory(directory) = &sandbox.writable {
        copy_files(directory, &saved)?;
    }

    mounted.freeze()?;
    Ok(size(&saved)?)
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
        // `runsc` may print the stacks of its threads after what went wrong.
        let printed = String::from_utf8_lossy(&output.stderr);
        let reason = printed.trim().lines().next().unwrap_or_default();
        return Err(Error::internal(format!("{what} failed: {reason}")));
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
        // Some releases compress by default, and then write one file.
        "--compression=none".into(),
        path_flag("--image-path=", &sandbox.saved()),
        CONTAINER.into(),
    ];
    become_runsc(sandbox, command)
}

fn become_runsc(sandbox: &Sandbox, command: Vec<OsString>) -> Result<Infallible> {
    set_parent_process_death_signal(Some(Signal::KILL))?;
    // `runsc` finds its own children in /proc, by their IDs in this namespace.
    unshare(CloneFlags::CLONE_NEWNS)?;
    mount(
        "proc",
        "/proc",
        "proc",
        MountFlags::NOSUID | MountFlags::NODEV | MountFlags::NOEXEC,
        None::<&CStr>,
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
        // The agent connects to the host's sockets in the channel directory. A
        // sandbox that may also bind some there can't be saved.
        "--host-uds=open".into(),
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

fn grow(backing: &Path, target: &Path) -> Result<()> {
    let bytes = fs::metadata(backing)?.len();
    Ok(files::grow_ext4(&File::open(target)?, bytes)?)
}

#[derive(Default)]
struct Mounted {
    targets: Vec<PathBuf>,

    disks: Vec<Mount>,

    // Where the disks are mounted that stand still.
    frozen: Vec<PathBuf>,

    // The last volume that the worker wanted to read.
    still: Option<Held>,

    // When the volumes were last measured.
    measured: Option<Instant>,
}

struct Held {
    request: StillRequest,

    // `None` once it goes on, although the worker may still want it.
    until: Option<Instant>,
}

struct Mount {
    backing: PathBuf,

    target: PathBuf,
}

impl Mounted {
    fn assemble(&mut self, sandbox: &Sandbox) -> Result<()> {
        if let Writable::Disk(disk) = &sandbox.writable {
            self.disk(disk, &sandbox.store(), false)?;
        }

        for directory in [sandbox.upper(), sandbox.work(), sandbox.data()] {
            layer_directory(&directory)?;
        }

        if sandbox.containers_mib.is_some() {
            layer_directory(&sandbox.containers())?;
        }

        for (index, dataset) in sandbox.datasets.iter().enumerate() {
            if dataset.source.is_none() {
                layer_directory(&sandbox.written_dataset(index))?;
            }
        }

        for (index, volume) in sandbox.volumes.iter().enumerate() {
            let target = sandbox.volume(index);
            self.disk(&volume.backing, &target, volume.read_only)?;
            // The file may have become larger. The volume works without the rest
            // of it.
            if !volume.read_only
                && let Err(error) = grow(&volume.backing, &target)
            {
                diagnostic::warning!(
                    "the volume at {} did not grow: {}",
                    volume.target,
                    error.report()
                );
            }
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
            "overlay",
            &root,
            "overlay",
            MountFlags::NODEV,
            CString::new(options).map_err(io::Error::from)?.as_c_str(),
        )?;
        self.targets.push(root);
        Ok(())
    }

    // `mount` sets up a loop device that the kernel frees with the mount, and
    // reuses the device when the file still has one.
    fn disk(&mut self, backing: &Path, target: &Path, read_only: bool) -> Result<()> {
        let access = if read_only { "ro" } else { "rw" };
        let mut command = Command::new("mount");
        command
            .args(["-t", "ext4", "-o"])
            .arg(format!("loop,nosuid,nodev,errors=remount-ro,{access}"))
            .arg(backing)
            .arg(target)
            .stdin(Stdio::null());
        run(&mut command, "mounting a sandbox disk")?;
        self.targets.push(target.to_owned());
        self.disks.push(Mount {
            backing: backing.to_owned(),
            target: target.to_owned(),
        });
        // A launcher that was killed may have left the disk frozen, which the
        // kernel keeps for its next mount. Any other can't be thawed.
        let _ = run(&mut fsfreeze("--unfreeze", target), "thawing a disk");
        Ok(())
    }

    fn measure(&mut self, sandbox: &Sandbox) -> Result<()> {
        if self
            .measured
            .is_some_and(|at| at.elapsed() < MEASURE_INTERVAL)
        {
            return Ok(());
        }

        self.measured = Some(Instant::now());
        for (index, volume) in sandbox.volumes.iter().enumerate() {
            let usage = Usage {
                measured_at: UnixMillis::now(),
                filesystem: FilesystemUse::of(&File::open(sandbox.volume(index))?)?,
            };
            capsid_host::atomic_json(&volume.usage, &usage)?;
        }
        Ok(())
    }

    // Writes out what the host still has to write to the disks, and keeps their
    // files as they are.
    fn freeze(&mut self) -> Result<()> {
        for Mount { target, .. } in &self.disks {
            run(&mut fsfreeze("--freeze", target), "freezing a sandbox disk")?;
            self.frozen.push(target.clone());
        }
        Ok(())
    }

    // Lets the volume that the worker asks for stand still, and those go on that
    // it is done with.
    fn answer_still(&mut self, sandbox: &Sandbox) -> Result<()> {
        let request: Option<StillRequest> =
            capsid_host::read_json_optional(&sandbox.still_request())?;
        if let Some(held) = &self.still
            && request.as_ref() == Some(&held.request)
        {
            if held.until.is_some_and(|until| until <= Instant::now()) {
                self.end_still(sandbox)?;
            }
            return Ok(());
        }

        self.end_still(sandbox)?;
        self.still = None;
        let Some(request) = request else {
            return Ok(());
        };
        let frozen = run(
            &mut fsfreeze("--freeze", &sandbox.volume(request.volume)),
            "freezing a volume",
        );
        let most = Duration::from_millis(request.most_ms);
        let result = StillResult {
            id: request.id,
            error: frozen.as_ref().err().map(reason::of),
        };
        self.still = Some(Held {
            request,
            until: frozen.is_ok().then(|| Instant::now() + most),
        });
        if let Err(error) = capsid_host::atomic_json(&sandbox.still_result(), &result) {
            // The worker gives up on an answer that it doesn't get.
            diagnostic::warning!("answering for a volume: {}", error.report());
            self.end_still(sandbox)?;
        }
        Ok(())
    }

    fn end_still(&mut self, sandbox: &Sandbox) -> Result<()> {
        let Some(held) = &mut self.still else {
            return Ok(());
        };
        fs::remove_file(sandbox.still_result()).ignore_not_found()?;
        if held.until.take().is_some() {
            run(
                &mut fsfreeze("--unfreeze", &sandbox.volume(held.request.volume)),
                "thawing a volume",
            )?;
        }
        Ok(())
    }

    fn thaw(&mut self) -> Result<()> {
        while let Some(target) = self.frozen.pop() {
            run(
                &mut fsfreeze("--unfreeze", &target),
                "thawing a sandbox disk",
            )?;
        }
        Ok(())
    }

    fn release(self) -> Result<()> {
        for target in self.targets.iter().rev() {
            unmount(target, UnmountFlags::empty())?;
        }

        // The sandbox's processes had their own copies of these mounts, which
        // the kernel drops a moment after the last of them exits.
        poll_until(RELEASE_TIMEOUT, RELEASE_POLL_INTERVAL, || {
            Ok::<_, Error>((!attached(&self.disks)?).then_some(()))
        })?
        .ok_or_else(|| Error::timed_out("a sandbox disk is still mounted"))
    }
}

fn fsfreeze(flag: &str, target: &Path) -> Command {
    let mut command = Command::new("fsfreeze");
    command.arg(flag).arg(target).stdin(Stdio::null());
    command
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

fn attached(disks: &[Mount]) -> Result<bool> {
    if disks.is_empty() {
        return Ok(false);
    }

    for device in fs::read_dir(BLOCK_DEVICES)? {
        let backing = device?.path().join("loop/backing_file");
        if let Some(backing) = fs::read_to_string(backing).ignore_not_found()?
            && disks
                .iter()
                .any(|disk| disk.backing == Path::new(backing.trim_end()))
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
