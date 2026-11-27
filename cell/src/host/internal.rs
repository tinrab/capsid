use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs, io,
    path::PathBuf,
    process::Command,
    str::FromStr,
};

use cell_model::{
    AttemptId, DiskStagingId, InstanceId, PreparationId, ProcessIdentity, VolumeId, WorkloadId,
};

use crate::{
    disk,
    error::{Error, Result},
    helper_process, preparation, supervisor, volume,
};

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Invocation {
    pub state_dir: PathBuf,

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
}

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("missing internal command name")]
    MissingName,

    #[error("unknown internal command {0:?}")]
    UnknownName(OsString),

    #[error("unexpected internal command argument {0:?}")]
    Unexpected(OsString),

    #[error("internal command flag --{0} is missing")]
    Missing(&'static str),

    #[error("internal command flag --{0} has an invalid value")]
    Invalid(&'static str),
}

impl Task {
    fn name(&self) -> &'static str {
        match self {
            Self::PrepareImage { .. } => "prepare-image",
            Self::PrepareImageWorker { .. } => "prepare-image-worker",
            Self::FormatPrivateDisk { .. } => "format-private-disk",
            Self::PrepareVolume { .. } => "prepare-volume",
            Self::PublishService { .. } => "publish-service",
            Self::Supervise { .. } => "supervise",
            Self::NetworkGateway { .. } => "network-gateway",
            Self::NetworkProxy { .. } => "network-proxy",
            Self::NetworkDns { .. } => "network-dns",
        }
    }

    fn flags(&self) -> Vec<(&'static str, String)> {
        let owner = |owner: &ProcessIdentity| {
            [
                (OWNER_PID, owner.pid.to_string()),
                (OWNER_START_TICKS, owner.start_ticks.to_string()),
            ]
        };
        match self {
            Self::PrepareImage { id } => vec![(ID, id.to_string())],
            Self::PrepareImageWorker { id, owner: process } => {
                let mut flags = vec![(ID, id.to_string())];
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
                    (ATTEMPT, attempt.to_string()),
                    (INSTANCE, instance.to_string()),
                    (STAGING, staging.to_string()),
                ];
                flags.extend(owner(process));
                flags
            }
            Self::PrepareVolume { id } => vec![(ID, id.to_string())],
            Self::PublishService { workload } => vec![(WORKLOAD, workload.to_string())],
            Self::Supervise { attempt }
            | Self::NetworkGateway { attempt }
            | Self::NetworkProxy { attempt }
            | Self::NetworkDns { attempt } => vec![(ATTEMPT, attempt.to_string())],
        }
    }

    fn parse(name: &OsStr, flags: &mut Flags) -> Result<Self, ParseError> {
        Ok(match name.to_str() {
            Some("prepare-image") => Self::PrepareImage {
                id: flags.take(ID)?,
            },
            Some("prepare-image-worker") => Self::PrepareImageWorker {
                id: flags.take(ID)?,
                owner: flags.owner()?,
            },
            Some("format-private-disk") => Self::FormatPrivateDisk {
                instance: flags.take(INSTANCE)?,
                attempt: flags.take(ATTEMPT)?,
                staging: flags.take(STAGING)?,
                owner: flags.owner()?,
            },
            Some("prepare-volume") => Self::PrepareVolume {
                id: flags.take(ID)?,
            },
            Some("publish-service") => Self::PublishService {
                workload: flags.take(WORKLOAD)?,
            },
            Some("supervise") => Self::Supervise {
                attempt: flags.take(ATTEMPT)?,
            },
            Some("network-gateway") => Self::NetworkGateway {
                attempt: flags.take(ATTEMPT)?,
            },
            Some("network-proxy") => Self::NetworkProxy {
                attempt: flags.take(ATTEMPT)?,
            },
            Some("network-dns") => Self::NetworkDns {
                attempt: flags.take(ATTEMPT)?,
            },
            _ => return Err(ParseError::UnknownName(name.to_owned())),
        })
    }
}

impl Invocation {
    pub fn new(state_dir: impl Into<PathBuf>, task: Task) -> Self {
        Self {
            state_dir: state_dir.into(),
            task,
        }
    }

    pub fn args(&self) -> Vec<OsString> {
        let mut args = vec![
            OsString::from(SUBCOMMAND),
            OsString::from(self.task.name()),
            OsString::from(format!("--{STATE_DIR}")),
            self.state_dir.clone().into_os_string(),
        ];
        for (flag, value) in self.task.flags() {
            args.push(OsString::from(format!("--{flag}")));
            args.push(OsString::from(value));
        }
        args
    }

    pub fn command(&self, program: impl AsRef<OsStr>) -> Command {
        let mut command = Command::new(program);
        command.args(self.args());
        command
    }

    pub(crate) fn reexec(&self) -> Command {
        self.command(SELF_EXECUTABLE)
    }

    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self, ParseError> {
        let mut args = args.into_iter();
        let name = args.next().ok_or(ParseError::MissingName)?;
        let mut flags = Flags::parse(args)?;
        let state_dir = PathBuf::from(flags.take_raw(STATE_DIR)?);
        let task = Task::parse(&name, &mut flags)?;
        if let Some(flag) = flags.values.into_keys().next() {
            return Err(ParseError::Unexpected(OsString::from(format!("--{flag}"))));
        }
        Ok(Self { state_dir, task })
    }
}

pub(crate) fn executable() -> io::Result<PathBuf> {
    fs::read_link(SELF_EXECUTABLE)
}

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<()> {
    let Invocation { state_dir, task } = Invocation::parse(args)
        .map_err(|error| Error::invalid("invalid internal task").with_source(error))?;
    let state = state_dir.as_path();
    match task {
        Task::PrepareImage { id } => preparation::run_guard(state, id),
        Task::PrepareImageWorker { id, owner } => preparation::run_executor(state, id, owner),
        Task::FormatPrivateDisk {
            instance,
            attempt,
            staging,
            owner,
        } => disk::run_formatter(state, instance, attempt, staging, owner),
        Task::PrepareVolume { id } => volume::run_provisioner(state, id),
        Task::PublishService { workload } => helper_process::run_publisher(state, workload),
        Task::Supervise { attempt } => supervisor::run_supervisor(state, attempt),
        Task::NetworkGateway { attempt } => helper_process::run_gateway(state, attempt),
        Task::NetworkProxy { attempt } => helper_process::run_proxy(state, attempt),
        Task::NetworkDns { attempt } => helper_process::run_dns(state, attempt),
    }
}

struct Flags {
    values: BTreeMap<String, OsString>,
}

impl Flags {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Self, ParseError> {
        let mut values = BTreeMap::new();
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            let Some(flag) = arg.to_str().and_then(|arg| arg.strip_prefix("--")) else {
                return Err(ParseError::Unexpected(arg));
            };
            let value = args
                .next()
                .ok_or_else(|| ParseError::Unexpected(arg.clone()))?;
            if values.insert(flag.to_owned(), value).is_some() {
                return Err(ParseError::Unexpected(arg));
            }
        }
        Ok(Self { values })
    }

    fn take_raw(&mut self, flag: &'static str) -> Result<OsString, ParseError> {
        self.values.remove(flag).ok_or(ParseError::Missing(flag))
    }

    fn take<T: FromStr>(&mut self, flag: &'static str) -> Result<T, ParseError> {
        self.take_raw(flag)?
            .to_str()
            .and_then(|value| value.parse().ok())
            .ok_or(ParseError::Invalid(flag))
    }

    fn owner(&mut self) -> Result<ProcessIdentity, ParseError> {
        Ok(ProcessIdentity {
            pid: self.take(OWNER_PID)?,
            start_ticks: self.take(OWNER_START_TICKS)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::Result;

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
                owner,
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
        ] {
            let invocation = Invocation::new("/var/lib/cell", task);
            let args = invocation.args();
            assert_eq!(args[0], SUBCOMMAND);
            assert_eq!(Invocation::parse(args.into_iter().skip(1))?, invocation);
        }
        Ok(())
    }

    #[test]
    fn test_unknown_and_missing_flags_are_rejected() {
        let parse = |args: &[&str]| Invocation::parse(args.iter().map(OsString::from));
        assert!(matches!(
            parse(&["supervise", "--state-dir", "/state"]),
            Err(ParseError::Missing(ATTEMPT))
        ));
        assert!(matches!(
            parse(&["supervise", "--state-dir", "/state", "--attempt", "x"]),
            Err(ParseError::Invalid(ATTEMPT))
        ));
        assert!(matches!(
            parse(&["mystery", "--state-dir", "/state"]),
            Err(ParseError::UnknownName(_))
        ));
        assert!(matches!(
            parse(&[
                "supervise",
                "--state-dir",
                "/state",
                "--attempt",
                &AttemptId::new().to_string(),
                "--extra",
                "1",
            ]),
            Err(ParseError::Unexpected(_))
        ));
    }
}
