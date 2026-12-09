use std::{
    collections::BTreeMap,
    ffi::{OsStr, OsString},
    fs, io,
    path::PathBuf,
    process::Command,
    str::FromStr,
};

use capsid_model::{
    AttemptId, DiskStagingId, InstanceId, PreparationId, ProcessIdentity, VolumeId, WorkloadId,
};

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

const PREPARE_IMAGE: &str = "prepare-image";

const PREPARE_IMAGE_WORKER: &str = "prepare-image-worker";

const FORMAT_PRIVATE_DISK: &str = "format-private-disk";

const PREPARE_VOLUME: &str = "prepare-volume";

const PUBLISH_SERVICE: &str = "publish-service";

const SUPERVISE: &str = "supervise";

const NETWORK_GATEWAY: &str = "network-gateway";

const NETWORK_PROXY: &str = "network-proxy";

const NETWORK_DNS: &str = "network-dns";

const HOST_UNPACK: &str = "host-unpack";

const HOST_LAUNCH: &str = "host-launch";

const HOST_INIT: &str = "host-init";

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
}

impl Task {
    fn name(&self) -> &'static str {
        match self {
            Self::PrepareImage { .. } => PREPARE_IMAGE,
            Self::PrepareImageWorker { .. } => PREPARE_IMAGE_WORKER,
            Self::FormatPrivateDisk { .. } => FORMAT_PRIVATE_DISK,
            Self::PrepareVolume { .. } => PREPARE_VOLUME,
            Self::PublishService { .. } => PUBLISH_SERVICE,
            Self::Supervise { .. } => SUPERVISE,
            Self::NetworkGateway { .. } => NETWORK_GATEWAY,
            Self::NetworkProxy { .. } => NETWORK_PROXY,
            Self::NetworkDns { .. } => NETWORK_DNS,
            Self::HostUnpack { .. } => HOST_UNPACK,
            Self::HostLaunch { .. } => HOST_LAUNCH,
            Self::HostInit { .. } => HOST_INIT,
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
            | Self::NetworkDns { attempt }
            | Self::HostUnpack { attempt }
            | Self::HostLaunch { attempt }
            | Self::HostInit { attempt } => vec![(ATTEMPT, attempt.to_string())],
        }
    }

    fn parse(name: &OsStr, flags: &mut Flags) -> Result<Self> {
        Ok(match name.to_str() {
            Some(PREPARE_IMAGE) => Self::PrepareImage {
                id: flags.take(ID)?,
            },
            Some(PREPARE_IMAGE_WORKER) => Self::PrepareImageWorker {
                id: flags.take(ID)?,
                owner: flags.owner()?,
            },
            Some(FORMAT_PRIVATE_DISK) => Self::FormatPrivateDisk {
                instance: flags.take(INSTANCE)?,
                attempt: flags.take(ATTEMPT)?,
                staging: flags.take(STAGING)?,
                owner: flags.owner()?,
            },
            Some(PREPARE_VOLUME) => Self::PrepareVolume {
                id: flags.take(ID)?,
            },
            Some(PUBLISH_SERVICE) => Self::PublishService {
                workload: flags.take(WORKLOAD)?,
            },
            Some(SUPERVISE) => Self::Supervise {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(NETWORK_GATEWAY) => Self::NetworkGateway {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(NETWORK_PROXY) => Self::NetworkProxy {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(NETWORK_DNS) => Self::NetworkDns {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(HOST_UNPACK) => Self::HostUnpack {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(HOST_LAUNCH) => Self::HostLaunch {
                attempt: flags.take(ATTEMPT)?,
            },
            Some(HOST_INIT) => Self::HostInit {
                attempt: flags.take(ATTEMPT)?,
            },
            _ => return Err(Error::invalid(format!("unknown internal command {name:?}"))),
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

    pub fn reexec(&self) -> Command {
        self.command(SELF_EXECUTABLE)
    }

    pub fn parse(args: impl IntoIterator<Item = OsString>) -> Result<Self> {
        let mut args = args.into_iter();
        let name = args
            .next()
            .ok_or(Error::invalid("missing internal command name"))?;
        let mut flags = Flags::parse(args)?;
        let state_dir = PathBuf::from(flags.take_raw(STATE_DIR)?);
        let task = Task::parse(&name, &mut flags)?;
        if let Some(flag) = flags.values.into_keys().next() {
            return Err(unexpected(&OsString::from(format!("--{flag}"))));
        }
        Ok(Self { state_dir, task })
    }
}

pub fn executable() -> io::Result<PathBuf> {
    fs::read_link(SELF_EXECUTABLE)
}

fn unexpected(arg: &OsStr) -> Error {
    Error::invalid(format!("unexpected internal command argument {arg:?}"))
}

struct Flags {
    values: BTreeMap<String, OsString>,
}

impl Flags {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Self> {
        let mut values = BTreeMap::new();
        let mut args = args.peekable();
        while let Some(arg) = args.next() {
            let Some(flag) = arg.to_str().and_then(|arg| arg.strip_prefix("--")) else {
                return Err(unexpected(&arg));
            };
            let value = args.next().ok_or_else(|| unexpected(&arg))?;
            if values.insert(flag.to_owned(), value).is_some() {
                return Err(unexpected(&arg));
            }
        }
        Ok(Self { values })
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
            Task::HostUnpack { attempt },
            Task::HostLaunch { attempt },
            Task::HostInit { attempt },
        ] {
            let invocation = Invocation::new("/var/lib/capsid", task);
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
