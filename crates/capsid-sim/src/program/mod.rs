// The processes of a simulated sandbox that runs a program: one that makes the
// namespaces, and in them the first process, which starts the program, carries
// its connections, and answers its DNS. What the program sees is what it has in
// a sandbox: the guest API at its address, and the names of its network.

mod netlink;
mod network;

use std::{
    collections::BTreeMap,
    env, fs, io,
    path::{Path, PathBuf},
    process::{self, Command, ExitCode, Stdio},
    thread,
};

use capsid_attempt::private_network::Context;
use capsid_core::{Category, ErrorReport as _, diagnostic, named_enum};
use capsid_error::{Error, Result};
use capsid_host::read_json;
use capsid_model::AttemptId;
use capsid_protocol::network::RESOLV_CONF;
use capsid_runtime::host;
use nix::{
    sys::{
        signal::{self, Signal},
        wait::{WaitStatus, wait},
    },
    unistd::Pid,
};
use rustix::{
    mount::{MountFlags, MountPropagationFlags, mount, mount_bind, mount_change},
    process::{Signal as Death, set_parent_process_death_signal},
};
use serde::{Deserialize, Serialize};

// The hidden command of the binary that runs these processes.
pub const COMMAND: &str = "sim-program";

const RESOLVER: &str = "/etc/resolv.conf";

// Where the SDKs look for the guest API.
const GUEST_SOCKET: &str = "CAPSID_SOCKET";

const NAME_SERVICES: &str = "/etc/nsswitch.conf";

// The C library asks these before the sandbox's own server.
const NAME_CACHES: [&str; 2] = ["/run/nscd", "/run/systemd/resolve"];

// What a shell answers for a program that a signal ended.
pub(crate) const SIGNAL_CODE: i32 = 128;

// What one simulated sandbox runs, which the simulator writes for its
// processes.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Launch {
    pub(crate) attempt: AttemptId,

    pub(crate) argv: Vec<String>,

    pub(crate) environment: BTreeMap<String, String>,

    pub(crate) stop_signal: i32,

    // The socket that answers the guest API.
    pub(crate) guest_api: PathBuf,

    // The socket through which others reach the program's ports.
    pub(crate) ports: PathBuf,

    pub(crate) network: Option<Context>,

    // The directories of this machine that the program doesn't see, each with the
    // one in its place.
    pub(crate) volumes: BTreeMap<PathBuf, PathBuf>,
}

named_enum! {
    // What the simulator tells the first process, one in a line.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub(crate) enum Order {
        Stop = "stop",
        Pause = "pause",
        Resume = "resume",
    }
}

// Which of the two processes this one is.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Launch,

    First,
}

// Runs the process of the sandbox that `file` describes. It ends as the
// program does.
pub fn run(stage: Stage, file: &Path) -> Result<ExitCode> {
    match stage {
        Stage::Launch => {
            let mut first = Command::new(env::current_exe()?);
            first.args([COMMAND, "--first"]).arg(file);
            let ended = host::launch(first)?;
            Ok(ended
                .code()
                .and_then(|code| u8::try_from(code).ok())
                .map_or(ExitCode::FAILURE, ExitCode::from))
        }
        Stage::First => first(file),
    }
}

fn first(file: &Path) -> Result<ExitCode> {
    set_parent_process_death_signal(Some(Death::KILL))?;
    let launch: Launch = read_json(file)?;
    mount_change(
        "/",
        MountPropagationFlags::REC | MountPropagationFlags::PRIVATE,
    )?;
    show_processes()?;
    for (path, volume) in &launch.volumes {
        mount_bind(volume, path).map_err(|error| {
            Error::invalid(format!(
                "{} has to be a directory of this machine, since a volume takes its place",
                path.display()
            ))
            .with_source(error)
        })?;
    }

    if launch.network.is_some() {
        resolve_names(file)?;
    }

    network::serve(&launch)?;
    let (program, arguments) = launch
        .argv
        .split_first()
        .ok_or_else(|| Error::invalid("a simulated sandbox has no program"))?;
    let program = Command::new(program)
        .args(arguments)
        .envs(&launch.environment)
        // This machine may have a daemon, whose socket the SDKs would find first.
        .env(GUEST_SOCKET, &launch.guest_api)
        .stdin(Stdio::null())
        .spawn()
        .map_err(|error| Error::invalid(format!("{program} didn't start")).with_source(error))?;
    let program = Pid::from_raw(
        i32::try_from(program.id())
            .map_err(|error| Error::out_of_range("process ID").with_source(error))?,
    );
    let stop = Signal::try_from(launch.stop_signal).map_err(io::Error::from)?;
    thread::spawn(move || obey(program, stop));
    let code = wait_for(program)?;
    // The kernel ends whatever the program left behind.
    process::exit(code);
}

// The program's own processes, instead of those of the machine. A container
// that the simulator runs in may refuse it, and then they stay.
fn show_processes() -> Result<()> {
    let quiet = MountFlags::NOSUID | MountFlags::NODEV | MountFlags::NOEXEC;
    match mount("proc", "/proc", "proc", quiet, None).map_err(Error::from) {
        Err(error) if error.category() == Category::PermissionDenied => Ok(()),
        mounted => mounted,
    }
}

// Has the C library ask the sandbox's DNS server and nobody else.
fn resolve_names(file: &Path) -> Result<()> {
    let settings = [
        (RESOLVER, "resolver", RESOLV_CONF),
        (NAME_SERVICES, "names", "hosts: files dns\n"),
    ];
    for (path, kind, contents) in settings {
        let ours = file.with_extension(kind);
        fs::write(&ours, contents)?;
        if Path::new(path).try_exists()? {
            mount_bind(&ours, path)?;
        }
    }

    for cache in NAME_CACHES {
        if Path::new(cache).try_exists()? {
            mount("tmpfs", cache, "tmpfs", MountFlags::empty(), None)?;
        }
    }
    Ok(())
}

// Does what the simulator says until it says no more.
fn obey(program: Pid, stop: Signal) {
    // Everyone but this process.
    let everyone = Pid::from_raw(-1);
    for line in io::stdin().lines().map_while(io::Result::ok) {
        let sent = match line.parse() {
            Ok(Order::Stop) => signal::kill(program, stop),
            Ok(Order::Pause) => signal::kill(everyone, Signal::SIGSTOP),
            Ok(Order::Resume) => signal::kill(everyone, Signal::SIGCONT),
            Err(_) => continue,
        };
        if let Err(error) = sent {
            diagnostic::error!("a simulated sandbox can't {line}: {}", error.report());
        }
    }
}

// Reaps every process until the program has ended.
fn wait_for(program: Pid) -> Result<i32> {
    loop {
        match wait().map_err(io::Error::from)? {
            WaitStatus::Exited(pid, code) if pid == program => return Ok(code),
            WaitStatus::Signaled(pid, signal, _) if pid == program => {
                return Ok(SIGNAL_CODE + signal as i32);
            }
            _ => {}
        }
    }
}
