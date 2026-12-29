use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::{fd::AsFd, unix::fs::MetadataExt},
    path::{Path, PathBuf},
    process::{Child, ExitStatus},
    time::Duration,
};

use capsid_core::{IgnoreNotFound, millis, procfs};
use capsid_model::{ProcessIdentity, time::BootId};
use rustix::{
    io::Errno,
    process::{self, Pid, PidfdFlags, Resource, Rlimit, Signal},
    thread::{self, LinkNameSpaceType},
    time::{self, ClockId},
};
use serde::{Deserialize, Serialize};

use crate::{
    boot_time::BootTime,
    conversion::to_i32,
    error::{Error, Result},
};

// A helper waits for this byte on its stdin before it acts, so that its parent
// can record the helper's identity first.
const START_TOKEN: [u8; 1] = *b"G";

// Short-lived commands, such as the network setup tools, exit within a few
// milliseconds, so their exit is checked often.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

// A service under systemd starts with 1024 and may have this many. Each
// connection that it passes on takes two.
const SERVICE_DESCRIPTORS: u64 = 524_288;

const OWN_NAMESPACES: &str = "/proc/self/ns";

pub fn boot_id() -> io::Result<BootId> {
    Ok(BootId::from_uuid(procfs::boot_id()?))
}

// A process and the boot it started on. After a reboot another process may have
// the same identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProcessOnBoot {
    #[serde(flatten)]
    pub process: ProcessIdentity,

    pub boot: BootId,
}

impl ProcessOnBoot {
    pub fn current() -> Result<Self> {
        Ok(Self {
            process: process_identity(process::getpid().as_raw_pid().unsigned_abs())?,
            boot: boot_id()?,
        })
    }

    // Whether the process still runs, on a host whose current boot is `boot`.
    pub fn is_live(&self, boot: &BootId) -> Result<bool> {
        Ok(self.boot == *boot && process_is_live(&self.process)?)
    }
}

pub fn process_identity(pid: u32) -> Result<ProcessIdentity> {
    inspect_process(pid)?.ok_or_else(|| Error::not_found("process is no longer live"))
}

pub fn inspect_process(pid: u32) -> Result<Option<ProcessIdentity>> {
    let stat = procfs::stat(pid)?;
    Ok((!stat.exited()).then_some(ProcessIdentity {
        pid,
        start_ticks: stat.start_ticks,
    }))
}

pub fn process_is_live(identity: &ProcessIdentity) -> Result<bool> {
    Ok(inspect_process(identity.pid)
        .ignore_not_found()?
        .flatten()
        .as_ref()
        == Some(identity))
}

pub fn detach_supervisor_session() -> io::Result<()> {
    // An orphaned process group with a stopped VMM receives kernel SIGHUP.
    // A separate session keeps daemon death from signalling its supervisor.
    match process::setsid() {
        // The main process of a systemd unit already leads a session of its own.
        // Only then is there one to ask for: `getsid` fails on a session from
        // outside this PID namespace.
        Err(Errno::PERM) if process::getsid(None)? == process::getpid() => Ok(()),
        result => {
            result?;
            Ok(())
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Namespace {
    User,

    Network,

    // This process sees the files of the other one from then on.
    Mount,
}

// Moves this process into the namespaces `kinds` of `owner`, in that order,
// where they differ from its own. Joining a user or a mount namespace needs a
// process with one thread.
pub fn join_namespaces(owner: &ProcessIdentity, kinds: &[Namespace]) -> Result<()> {
    let directory = PathBuf::from(format!("/proc/{}/ns", owner.pid));
    let mut namespaces = Vec::new();
    for kind in kinds {
        let (kind, name) = match kind {
            Namespace::User => (LinkNameSpaceType::User, "user"),
            Namespace::Network => (LinkNameSpaceType::Network, "net"),
            Namespace::Mount => (LinkNameSpaceType::Mount, "mnt"),
        };
        let theirs = File::open(directory.join(name))?;
        let ours = fs::metadata(Path::new(OWN_NAMESPACES).join(name))?;
        namespaces.push((kind, theirs, ours));
    }

    // The descriptors name the owner's namespaces only if it was still the
    // owner after they were opened.
    if !process_is_live(owner)? {
        return Err(Error::internal(
            "the process whose namespaces a helper joins has exited",
        ));
    }

    for (kind, namespace, ours) in namespaces {
        let theirs = namespace.metadata()?;
        if (theirs.dev(), theirs.ino()) != (ours.dev(), ours.ino()) {
            thread::move_into_link_name_space(namespace.as_fd(), Some(kind))?;
        }
    }
    Ok(())
}

pub fn terminate_process(identity: &ProcessIdentity) -> Result<()> {
    let pid = Pid::from_raw(to_i32(identity.pid, "process identity PID")?)
        .ok_or_else(|| Error::invalid("invalid process identity"))?;
    let fd = match process::pidfd_open(pid, PidfdFlags::empty()) {
        Ok(fd) => fd,
        Err(Errno::SRCH) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if process_is_live(identity)? {
        process::pidfd_send_signal(&fd, Signal::KILL)?;
    }
    Ok(())
}

// Kills the process and answers whether it is gone within `timeout`; a zero
// timeout checks once.
pub fn terminate_and_confirm(identity: &ProcessIdentity, timeout: Duration) -> Result<bool> {
    terminate_process(identity)?;
    Ok(capsid_core::poll_until(timeout, POLL_INTERVAL, || {
        Ok::<_, Error>((!process_is_live(identity)?).then_some(()))
    })?
    .is_some())
}

// Waits up to `timeout` for the child to exit; a child still running then is
// killed and reaped, and None answers that it timed out.
pub fn wait_bounded(child: &mut Child, timeout: Duration) -> io::Result<Option<ExitStatus>> {
    let status = capsid_core::poll_until(timeout, POLL_INTERVAL, || child.try_wait())?;
    if status.is_none() {
        reap(child)?;
    }
    Ok(status)
}

// Kills the child if it still runs and waits for its exit.
pub fn reap(child: &mut Child) -> io::Result<ExitStatus> {
    if child.try_wait()?.is_none() {
        child.kill()?;
    }
    child.wait()
}

// Makes this process die with its parent, and answers whether that parent is
// still the live process `owner`.
pub fn bind_to_owner(owner: &ProcessIdentity) -> Result<bool> {
    process::set_parent_process_death_signal(Some(Signal::KILL))?;
    let parent = process::getppid().map(|pid| pid.as_raw_pid().unsigned_abs());
    Ok(parent == Some(owner.pid) && process_is_live(owner)?)
}

pub fn send_start_token(writer: &mut impl Write) -> io::Result<()> {
    writer.write_all(&START_TOKEN)
}

// Waits for the parent's start token and answers whether it was the token.
pub fn receive_start_token(reader: &mut impl Read) -> io::Result<bool> {
    let mut token = [0];
    reader.read_exact(&mut token)?;
    Ok(token == START_TOKEN)
}

pub fn boot_time() -> Result<BootTime> {
    let now = time::clock_gettime(ClockId::Boottime);
    Ok(BootTime {
        boot_id: boot_id()?,
        ms: millis(Duration::try_from(now).map_err(|error| {
            Error::internal("the clock of this boot is out of range").with_source(error)
        })?),
    })
}

// The effective capability mask, the `CapEff` line of /proc/self/status.
pub fn effective_capabilities() -> Result<u64> {
    let status = fs::read_to_string("/proc/self/status")?;
    let value = status
        .lines()
        .find_map(|line| line.strip_prefix("CapEff:"))
        .ok_or_else(|| Error::internal("process status has no CapEff line"))?;
    u64::from_str_radix(value.trim(), 16).map_err(|error| {
        Error::internal("process status has an invalid CapEff line").with_source(error)
    })
}

// Raises the open files this process may have, as far as the host allows it.
pub fn raise_descriptor_limit() -> io::Result<()> {
    let inherited = process::getrlimit(Resource::Nofile);
    let allowed = inherited.maximum.map_or(SERVICE_DESCRIPTORS, |maximum| {
        maximum.min(SERVICE_DESCRIPTORS)
    });
    if inherited.current.is_some_and(|current| current < allowed) {
        process::setrlimit(
            Resource::Nofile,
            Rlimit {
                current: Some(allowed),
                ..inherited
            },
        )?;
    }
    Ok(())
}

// Lowers each limit of this process to at most the given value, keeping a
// lower inherited one.
pub fn limit_resources(limits: &[(Resource, u64)]) -> io::Result<()> {
    for &(resource, limit) in limits {
        let inherited = process::getrlimit(resource);
        process::setrlimit(
            resource,
            Rlimit {
                current: Some(inherited.current.map_or(limit, |value| value.min(limit))),
                maximum: Some(inherited.maximum.map_or(limit, |value| value.min(limit))),
            },
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{env, fs::File, process::Command};

    use capsid_core::testing::Result;
    use rustix::{io::Errno, process};

    use super::*;

    #[test]
    fn test_termination_inspection_failure_does_not_certify_a_live_process_dead() -> Result {
        const CHILD: &str = "CAPSID_TEST_TERMINATION_FD_LIMIT";
        if env::var_os(CHILD).is_none() {
            let output = Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "process::tests::test_termination_inspection_failure_does_not_certify_a_live_process_dead",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()?;
            assert!(output.status.success(), "{output:?}");
            return Ok(());
        }
        // Only this isolated test process lowers its descriptor limit.
        let mut child = Command::new("sleep").arg("60").spawn()?;
        let result = (|| -> Result {
            let identity = process_identity(child.id())?;
            let previous = process::getrlimit(Resource::Nofile);
            process::setrlimit(
                Resource::Nofile,
                Rlimit {
                    current: Some(64),
                    ..previous
                },
            )?;
            let mut descriptors = Vec::new();
            loop {
                match File::open("/dev/null") {
                    Ok(fd) => descriptors.push(fd),
                    Err(error) if error.raw_os_error() == Some(Errno::MFILE.raw_os_error()) => {
                        break;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            // pidfd_open takes the last free slot. Inspecting /proc must fail
            // with EMFILE, rather than report death or return success.
            drop(descriptors.pop());
            let termination = terminate_process(&identity);
            drop(descriptors);
            process::setrlimit(Resource::Nofile, previous)?;
            let failed_with_emfile = matches!(
                termination,
                Err(Error::Io(error))
                    if error.raw_os_error() == Some(Errno::MFILE.raw_os_error())
            );
            assert!(
                failed_with_emfile && process_is_live(&identity)?,
                "inspection failure was not propagated for the live child"
            );
            Ok(())
        })();
        child.kill()?;
        child.wait()?;
        result
    }
}
