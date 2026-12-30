use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs, io, mem,
    path::PathBuf,
    process::Command,
    str::FromStr,
};

use capsid_core::named_enum;
use capsid_host::StateRoot;
use capsid_model::{AttemptId, DiskStagingId, InstanceId, ProcessIdentity, VolumeId, WorkloadId};
use serde::{Deserialize, Serialize};

use crate::{Error, Result};

pub const SUBCOMMAND: &str = "internal";

// A helper re-executes through this link, which keeps the exact executable
// inode even while a developer rebuild replaces the file.
const SELF_EXECUTABLE: &str = "/proc/self/exe";

const STATE_DIR: &str = "state-dir";

const ID: &str = "id";

const ATTEMPT: &str = "attempt";

const INSTANCE: &str = "instance";

const STAGING: &str = "staging";

const WORKLOAD: &str = "workload";

const OWNER_PID: &str = "owner-pid";

const OWNER_START_TICKS: &str = "owner-start-ticks";

const ROOT: &str = "root";

const DEVICES: &str = "devices";

const BYTES: &str = "bytes";

const TIMEOUT_MS: &str = "timeout-ms";

// What follows it is the program a task runs, and its arguments.
const PROGRAM: &str = "--";

named_enum! {
    // A task that only needs to know its attempt, by its name on the command
    // line.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum AttemptTask {
        Supervise = "supervise",

        // Answers DNS in an attempt's namespace, and carries private services
        // and what its egress policy allows.
        NetworkHelper = "network-helper",

        // Waits in the node's namespaces for a confined attempt's, then becomes
        // the `pasta` that connects them.
        NetworkUplink = "network-uplink",

        // Unpacks a host-runtime instance's image into its root, inside a user
        // namespace.
        HostUnpack = "host-unpack",

        // Creates a host-runtime attempt's namespaces and waits for them.
        HostLaunch = "host-launch",

        // The first process in those namespaces, which becomes the guest agent.
        HostInit = "host-init",

        // Unpacks a gVisor instance's image into the root its worker shares.
        GvisorUnpack = "gvisor-unpack",

        // Creates a gVisor attempt's namespaces and mounts, and waits for its
        // sandbox.
        GvisorLaunch = "gvisor-launch",

        // The first process of the sandbox's PID namespace, which becomes
        // `runsc`.
        GvisorInit = "gvisor-init",

        // Another process there, which becomes the `runsc` that saves the
        // sandbox.
        GvisorSave = "gvisor-save",
    }
}

named_enum! {
    // The names of the other tasks.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    enum TaskKind {
        CheckImage = "check-image",
        MakeImageDisk = "make-image-disk",
        FormatPrivateDisk = "format-private-disk",
        PrepareVolume = "prepare-volume",
        PublishService = "publish-service",
        Confine = "confine",
        Join = "join",
        LendMemory = "lend-memory",
        EdgeAddress = "edge-address",
        Leave = "leave",
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    pub state_dir: StateRoot,

    pub task: Task,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Task {
    // Reads the layers of a new image, which are a stranger's, and compares them
    // with their digests.
    CheckImage {
        id: AttemptId,
        owner: ProcessIdentity,
    },

    // Runs the builder VM that turns an image into a disk.
    MakeImageDisk {
        id: AttemptId,
    },

    FormatPrivateDisk {
        instance: InstanceId,
        attempt: AttemptId,
        staging: DiskStagingId,
        owner: ProcessIdentity,
    },

    PrepareVolume {
        id: VolumeId,
    },

    PublishService {
        workload: WorkloadId,
    },

    Attempt {
        kind: AttemptTask,
        attempt: AttemptId,
    },

    // Shuts a program in `root` with only `devices` of the host's `/dev`, and
    // runs it with no capabilities, as the jailer does for a jailed VMM.
    Confine {
        root: PathBuf,
        devices: Vec<String>,
        program: Vec<OsString>,
    },

    // Joins the user and network namespaces of `owner`, then runs a program:
    // a user systemd manager starts its units in namespaces of its own.
    Join {
        owner: ProcessIdentity,
        program: Vec<OsString>,
    },

    // Mounts `bytes` of the host's memory in the VM directory of the VMM `owner`,
    // for a snapshot of its guest.
    LendMemory {
        owner: ProcessIdentity,
        bytes: u64,
    },

    // Keeps the addresses that this host's edge shares with others, for as long
    // as the daemon holds its standard input.
    EdgeAddress,

    // Empties the host before it goes down. What can sleep gets this long for it.
    Leave {
        timeout_ms: u64,
    },
}

impl Task {
    pub(crate) fn name(&self) -> &'static str {
        let kind = match self {
            Self::CheckImage { .. } => TaskKind::CheckImage,
            Self::MakeImageDisk { .. } => TaskKind::MakeImageDisk,
            Self::FormatPrivateDisk { .. } => TaskKind::FormatPrivateDisk,
            Self::PrepareVolume { .. } => TaskKind::PrepareVolume,
            Self::PublishService { .. } => TaskKind::PublishService,
            Self::Attempt { kind, .. } => return kind.as_str(),
            Self::Confine { .. } => TaskKind::Confine,
            Self::Join { .. } => TaskKind::Join,
            Self::LendMemory { .. } => TaskKind::LendMemory,
            Self::EdgeAddress => TaskKind::EdgeAddress,
            Self::Leave { .. } => TaskKind::Leave,
        };
        kind.as_str()
    }

    fn flags(&self) -> Vec<(&'static str, OsString)> {
        let owner = |owner: &ProcessIdentity| {
            [
                (OWNER_PID, owner.pid.to_string().into()),
                (OWNER_START_TICKS, owner.start_ticks.to_string().into()),
            ]
        };
        match self {
            Self::MakeImageDisk { id } => vec![(ID, id.to_string().into())],
            Self::CheckImage { id, owner: process } => {
                let mut flags = vec![(ID, id.to_string().into())];
                flags.extend(owner(process));
                flags
            }
            Self::FormatPrivateDisk {
                instance,
                attempt,
                staging,
                owner: process,
            } => {
                let mut flags = vec![
                    (ATTEMPT, attempt.to_string().into()),
                    (INSTANCE, instance.to_string().into()),
                    (STAGING, staging.to_string().into()),
                ];
                flags.extend(owner(process));
                flags
            }
            Self::PrepareVolume { id } => vec![(ID, id.to_string().into())],
            Self::PublishService { workload } => vec![(WORKLOAD, workload.to_string().into())],
            Self::Attempt { attempt, .. } => vec![(ATTEMPT, attempt.to_string().into())],
            Self::Confine { root, devices, .. } => vec![
                (ROOT, root.as_os_str().to_owned()),
                (DEVICES, devices.join(",").into()),
            ],
            Self::Join { owner: process, .. } => owner(process).to_vec(),
            Self::LendMemory {
                owner: process,
                bytes,
            } => {
                let mut flags = vec![(BYTES, bytes.to_string().into())];
                flags.extend(owner(process));
                flags
            }
            Self::EdgeAddress => Vec::new(),
            Self::Leave { timeout_ms } => vec![(TIMEOUT_MS, timeout_ms.to_string().into())],
        }
    }

    fn program(&self) -> &[OsString] {
        match self {
            Self::Confine { program, .. } | Self::Join { program, .. } => program,
            _ => &[],
        }
    }

    fn parse(name: &OsStr, flags: &mut Flags) -> Result<Self> {
        let unknown = || Error::invalid(format!("unknown internal command \"{}\"", name.display()));
        let name = name.to_str().ok_or_else(unknown)?;
        if let Some(kind) = AttemptTask::from_name(name) {
            return Ok(Self::Attempt {
                kind,
                attempt: flags.take(ATTEMPT)?,
            });
        }

        Ok(match TaskKind::from_name(name).ok_or_else(unknown)? {
            TaskKind::CheckImage => Self::CheckImage {
                id: flags.take(ID)?,
                owner: flags.owner()?,
            },
            TaskKind::MakeImageDisk => Self::MakeImageDisk {
                id: flags.take(ID)?,
            },
            TaskKind::FormatPrivateDisk => Self::FormatPrivateDisk {
                instance: flags.take(INSTANCE)?,
                attempt: flags.take(ATTEMPT)?,
                staging: flags.take(STAGING)?,
                owner: flags.owner()?,
            },
            TaskKind::PrepareVolume => Self::PrepareVolume {
                id: flags.take(ID)?,
            },
            TaskKind::PublishService => Self::PublishService {
                workload: flags.take(WORKLOAD)?,
            },
            TaskKind::Confine => Self::Confine {
                root: PathBuf::from(flags.take_raw(ROOT)?),
                devices: flags
                    .take::<String>(DEVICES)?
                    .split(',')
                    .filter(|device| !device.is_empty())
                    .map(str::to_owned)
                    .collect(),
                program: mem::take(&mut flags.program),
            },
            TaskKind::Join => Self::Join {
                owner: flags.owner()?,
                program: mem::take(&mut flags.program),
            },
            TaskKind::LendMemory => Self::LendMemory {
                owner: flags.owner()?,
                bytes: flags.take(BYTES)?,
            },
            TaskKind::EdgeAddress => Self::EdgeAddress,
            TaskKind::Leave => Self::Leave {
                timeout_ms: flags.take(TIMEOUT_MS)?,
            },
        })
    }
}

impl Invocation {
    pub fn new(state_dir: &StateRoot, task: Task) -> Self {
        Self {
            state_dir: state_dir.clone(),
            task,
        }
    }

    pub fn of_attempt(state_dir: &StateRoot, kind: AttemptTask, attempt: AttemptId) -> Self {
        Self::new(state_dir, Task::Attempt { kind, attempt })
    }

    pub fn args(&self) -> Vec<OsString> {
        let mut args = vec![
            OsString::from(SUBCOMMAND),
            OsString::from(self.task.name()),
            OsString::from(format!("--{STATE_DIR}")),
            self.state_dir.as_os_str().to_owned(),
        ];
        for (flag, value) in self.task.flags() {
            args.push(OsString::from(format!("--{flag}")));
            args.push(value);
        }

        let program = self.task.program();
        if !program.is_empty() {
            args.push(OsString::from(PROGRAM));
            args.extend(program.iter().cloned());
        }
        args
    }

    pub fn command(&self, program: impl AsRef<OsStr>) -> Command {
        let mut command = Command::new(program);
        command.args(self.args());
        command
    }

    pub fn reexec(&self) -> Command {
        self.command(SELF_EXECUTABLE)
    }

    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self> {
        let mut args = args.into_iter();
        let name = args
            .next()
            .ok_or_else(|| Error::invalid("missing internal command name"))?;
        let mut flags = Flags::parse(args)?;
        let state_dir = StateRoot::new(flags.take_raw(STATE_DIR)?);
        let task = Task::parse(&name, &mut flags)?;
        if let Some(flag) = flags.values.into_keys().next() {
            return Err(unexpected(&OsString::from(format!("--{flag}"))));
        }

        if let Some(arg) = flags.program.first() {
            return Err(unexpected(arg));
        }
        Ok(Self { state_dir, task })
    }
}

pub fn executable() -> io::Result<PathBuf> {
    fs::read_link(SELF_EXECUTABLE)
}

fn unexpected(arg: &OsStr) -> Error {
    Error::invalid(format!(
        "unexpected internal command argument \"{}\"",
        arg.display()
    ))
}

struct Flags {
    values: BTreeMap<String, OsString>,

    program: Vec<OsString>,
}

impl Flags {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut values = BTreeMap::new();
        while let Some(arg) = args.next() {
            if arg == PROGRAM {
                return Ok(Self {
                    values,
                    program: args.collect(),
                });
            }

            let Some(flag) = arg.to_str().and_then(|arg| arg.strip_prefix("--")) else {
                return Err(unexpected(&arg));
            };
            let value = args.next().ok_or_else(|| unexpected(&arg))?;
            if values.insert(flag.to_owned(), value).is_some() {
                return Err(unexpected(&arg));
            }
        }
        Ok(Self {
            values,
            program: Vec::new(),
        })
    }

    fn take_raw(&mut self, flag: &'static str) -> Result<OsString> {
        self.values
            .remove(flag)
            .ok_or_else(|| Error::invalid(format!("internal command flag --{flag} is missing")))
    }

    fn take<T: FromStr>(&mut self, flag: &'static str) -> Result<T> {
        self.take_raw(flag)?
            .to_str()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| {
                Error::invalid(format!(
                    "internal command flag --{flag} has an invalid value"
                ))
            })
    }

    fn owner(&mut self) -> Result<ProcessIdentity> {
        Ok(ProcessIdentity {
            pid: self.take(OWNER_PID)?,
            start_ticks: self.take(OWNER_START_TICKS)?,
        })
    }
}
