use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs, io, mem,
    path::{Path, PathBuf},
    process::Command,
    str::FromStr,
};

use capsid_core::named_enum;
use capsid_host::StateRoot;
use capsid_model::{
    AttemptId, DiskStagingId, InstanceId, PreparationId, ProcessIdentity, VolumeId, WorkloadId,
};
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

// What follows it is the program a task runs, and its arguments.
const PROGRAM: &str = "--";

named_enum! {
    // The name of each task on the command line.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
    pub enum TaskKind {
        PrepareImage = "prepare-image",
        PrepareImageWorker = "prepare-image-worker",
        FormatPrivateDisk = "format-private-disk",
        PrepareVolume = "prepare-volume",
        PublishService = "publish-service",
        Supervise = "supervise",
        NetworkGateway = "network-gateway",
        NetworkProxy = "network-proxy",
        NetworkDns = "network-dns",
        NetworkUplink = "network-uplink",
        HostUnpack = "host-unpack",
        HostLaunch = "host-launch",
        HostInit = "host-init",
        GvisorUnpack = "gvisor-unpack",
        GvisorLaunch = "gvisor-launch",
        GvisorInit = "gvisor-init",
        GvisorSave = "gvisor-save",
        Confine = "confine",
        Join = "join",
        EdgeAddress = "edge-address",
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    pub state_dir: StateRoot,

    pub task: Task,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Task {
    PrepareImage {
        id: PreparationId,
    },

    PrepareImageWorker {
        id: PreparationId,
        owner: ProcessIdentity,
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

    Supervise {
        attempt: AttemptId,
    },

    NetworkGateway {
        attempt: AttemptId,
    },

    NetworkProxy {
        attempt: AttemptId,
    },

    NetworkDns {
        attempt: AttemptId,
    },

    // Waits in the node's namespaces for a confined attempt's, then becomes the
    // `pasta` that connects them.
    NetworkUplink {
        attempt: AttemptId,
    },

    // Unpacks a host-runtime instance's image into its root, inside a user
    // namespace.
    HostUnpack {
        attempt: AttemptId,
    },

    // Creates a host-runtime attempt's namespaces and waits for them.
    HostLaunch {
        attempt: AttemptId,
    },

    // The first process in those namespaces, which becomes the guest agent.
    HostInit {
        attempt: AttemptId,
    },

    // Unpacks a gVisor instance's image into the root its worker shares.
    GvisorUnpack {
        attempt: AttemptId,
    },

    // Creates a gVisor attempt's namespaces and mounts, and waits for its
    // sandbox.
    GvisorLaunch {
        attempt: AttemptId,
    },

    // The first process of the sandbox's PID namespace, which becomes `runsc`.
    GvisorInit {
        attempt: AttemptId,
    },

    // Another process there, which becomes the `runsc` that saves the sandbox.
    GvisorSave {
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

    // Keeps the addresses that this host's edge shares with others, for as long
    // as the daemon holds its standard input.
    EdgeAddress,
}

impl Task {
    pub fn kind(&self) -> TaskKind {
        match self {
            Self::PrepareImage { .. } => TaskKind::PrepareImage,
            Self::PrepareImageWorker { .. } => TaskKind::PrepareImageWorker,
            Self::FormatPrivateDisk { .. } => TaskKind::FormatPrivateDisk,
            Self::PrepareVolume { .. } => TaskKind::PrepareVolume,
            Self::PublishService { .. } => TaskKind::PublishService,
            Self::Supervise { .. } => TaskKind::Supervise,
            Self::NetworkGateway { .. } => TaskKind::NetworkGateway,
            Self::NetworkProxy { .. } => TaskKind::NetworkProxy,
            Self::NetworkDns { .. } => TaskKind::NetworkDns,
            Self::NetworkUplink { .. } => TaskKind::NetworkUplink,
            Self::HostUnpack { .. } => TaskKind::HostUnpack,
            Self::HostLaunch { .. } => TaskKind::HostLaunch,
            Self::HostInit { .. } => TaskKind::HostInit,
            Self::GvisorUnpack { .. } => TaskKind::GvisorUnpack,
            Self::GvisorLaunch { .. } => TaskKind::GvisorLaunch,
            Self::GvisorInit { .. } => TaskKind::GvisorInit,
            Self::GvisorSave { .. } => TaskKind::GvisorSave,
            Self::Confine { .. } => TaskKind::Confine,
            Self::Join { .. } => TaskKind::Join,
            Self::EdgeAddress => TaskKind::EdgeAddress,
        }
    }

    fn flags(&self) -> Vec<(&'static str, OsString)> {
        let owner = |owner: &ProcessIdentity| {
            [
                (OWNER_PID, owner.pid.to_string().into()),
                (OWNER_START_TICKS, owner.start_ticks.to_string().into()),
            ]
        };
        match self {
            Self::PrepareImage { id } => vec![(ID, id.to_string().into())],
            Self::PrepareImageWorker { id, owner: process } => {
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
            Self::Supervise { attempt }
            | Self::NetworkGateway { attempt }
            | Self::NetworkProxy { attempt }
            | Self::NetworkDns { attempt }
            | Self::NetworkUplink { attempt }
            | Self::HostUnpack { attempt }
            | Self::HostLaunch { attempt }
            | Self::HostInit { attempt }
            | Self::GvisorUnpack { attempt }
            | Self::GvisorLaunch { attempt }
            | Self::GvisorInit { attempt }
            | Self::GvisorSave { attempt } => vec![(ATTEMPT, attempt.to_string().into())],
            Self::Confine { root, devices, .. } => vec![
                (ROOT, root.as_os_str().to_owned()),
                (DEVICES, devices.join(",").into()),
            ],
            Self::Join { owner: process, .. } => owner(process).to_vec(),
            Self::EdgeAddress => Vec::new(),
        }
    }

    fn program(&self) -> &[OsString] {
        match self {
            Self::Confine { program, .. } | Self::Join { program, .. } => program,
            _ => &[],
        }
    }

    fn parse(name: &OsStr, flags: &mut Flags) -> Result<Self> {
        let kind = name.to_str().and_then(TaskKind::from_name).ok_or_else(|| {
            Error::invalid(format!("unknown internal command \"{}\"", name.display()))
        })?;
        Ok(match kind {
            TaskKind::PrepareImage => Self::PrepareImage {
                id: flags.take(ID)?,
            },
            TaskKind::PrepareImageWorker => Self::PrepareImageWorker {
                id: flags.take(ID)?,
                owner: flags.owner()?,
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
            TaskKind::Supervise => Self::Supervise {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::NetworkGateway => Self::NetworkGateway {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::NetworkProxy => Self::NetworkProxy {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::NetworkDns => Self::NetworkDns {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::NetworkUplink => Self::NetworkUplink {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::HostUnpack => Self::HostUnpack {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::HostLaunch => Self::HostLaunch {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::HostInit => Self::HostInit {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::GvisorUnpack => Self::GvisorUnpack {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::GvisorLaunch => Self::GvisorLaunch {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::GvisorInit => Self::GvisorInit {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::GvisorSave => Self::GvisorSave {
                attempt: flags.take(ATTEMPT)?,
            },
            TaskKind::Confine => Self::Confine {
                root: Path::new(&flags.take_raw(ROOT)?).to_owned(),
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
            TaskKind::EdgeAddress => Self::EdgeAddress,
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

    pub fn args(&self) -> Vec<OsString> {
        let mut args = vec![
            OsString::from(SUBCOMMAND),
            OsString::from(self.task.kind().as_str()),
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

#[cfg(test)]
mod tests {
    use capsid_core::{Category, testing::Result};

    use super::*;

    #[test]
    fn test_every_task_round_trips_through_its_arguments() -> Result {
        let owner = ProcessIdentity {
            pid: 42,
            start_ticks: 7,
        };
        let attempt = AttemptId::new();
        for task in [
            Task::PrepareImage {
                id: PreparationId::new(),
            },
            Task::PrepareImageWorker {
                id: PreparationId::new(),
                owner: owner.clone(),
            },
            Task::FormatPrivateDisk {
                instance: InstanceId::new(),
                attempt,
                staging: DiskStagingId::new(),
                owner: owner.clone(),
            },
            Task::PrepareVolume {
                id: VolumeId::new(),
            },
            Task::PublishService {
                workload: WorkloadId::new(),
            },
            Task::Supervise { attempt },
            Task::NetworkGateway { attempt },
            Task::NetworkProxy { attempt },
            Task::NetworkDns { attempt },
            Task::NetworkUplink { attempt },
            Task::HostUnpack { attempt },
            Task::HostLaunch { attempt },
            Task::HostInit { attempt },
            Task::GvisorUnpack { attempt },
            Task::GvisorLaunch { attempt },
            Task::GvisorInit { attempt },
            Task::GvisorSave { attempt },
            Task::Confine {
                root: PathBuf::from("/var/lib/capsid/attempts/a/vm"),
                devices: vec!["kvm".to_owned(), "net/tun".to_owned()],
                program: vec![
                    OsString::from("/usr/bin/firecracker"),
                    OsString::from("--no-api"),
                ],
            },
            Task::Join {
                owner: owner.clone(),
                program: vec![
                    OsString::from("/usr/bin/capsid"),
                    OsString::from("internal"),
                ],
            },
            Task::EdgeAddress,
        ] {
            let invocation = Invocation::new(&StateRoot::new("/var/lib/capsid"), task);
            let args = invocation.args();
            assert_eq!(args[0], SUBCOMMAND);
            assert_eq!(Invocation::parse(args.into_iter().skip(1))?, invocation);
        }
        Ok(())
    }

    #[test]
    fn test_unknown_and_missing_flags_are_rejected() {
        let parse = |args: &[&str]| {
            Invocation::parse(args.iter().map(OsString::from))
                .err()
                .map(|error| (error.category(), error.to_string()))
        };
        let invalid = |message: &str| Some((Category::InvalidInput, message.to_owned()));
        assert_eq!(
            parse(&["supervise", "--state-dir", "/state"]),
            invalid("internal command flag --attempt is missing")
        );
        assert_eq!(
            parse(&["supervise", "--state-dir", "/state", "--attempt", "x"]),
            invalid("internal command flag --attempt has an invalid value")
        );
        assert_eq!(
            parse(&["mystery", "--state-dir", "/state"]),
            invalid("unknown internal command \"mystery\"")
        );
        assert_eq!(
            parse(&[
                "supervise",
                "--state-dir",
                "/state",
                "--attempt",
                &AttemptId::new().to_string(),
                "--extra",
                "1",
            ]),
            invalid("unexpected internal command argument \"--extra\"")
        );
    }
}
