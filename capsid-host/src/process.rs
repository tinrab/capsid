use std::{
    fs,
    io::{self, Read, Write},
    process::{Child, ExitStatus},
    time::Duration,
};

use capsid_core::{IgnoreNotFound, procfs};
use capsid_model::{
    ProcessIdentity,
    time::{BootId, BootTime},
};
use rustix::process::{Resource, Rlimit};

use crate::error::{Error, Result};

// A helper waits for this byte on its stdin before it acts, so that its parent
// can record the helper's identity first.
const START_TOKEN: [u8; 1] = *b"G";

// Short-lived commands, such as the network setup tools, exit within a few
// milliseconds, so their exit is checked often.
const POLL_INTERVAL: Duration = Duration::from_millis(5);

pub fn boot_id() -> io::Result<BootId> {
    Ok(BootId::new(procfs::boot_id()?.to_string()))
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
    rustix::process::setsid()?;
    Ok(())
}

pub fn terminate_process(identity: &ProcessIdentity) -> Result<()> {
    let pid = i32::try_from(identity.pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| Error::invalid("invalid process identity"))?;
    let fd = match rustix::process::pidfd_open(pid, rustix::process::PidfdFlags::empty()) {
        Ok(fd) => fd,
        Err(rustix::io::Errno::SRCH) => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if process_is_live(identity)? {
        rustix::process::pidfd_send_signal(&fd, rustix::process::Signal::KILL)?;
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
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    let parent = rustix::process::getppid().map(|pid| pid.as_raw_pid().unsigned_abs());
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
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let ms = u64::try_from(now.tv_sec)?
        .saturating_mul(1000)
        .saturating_add(u64::try_from(now.tv_nsec)? / 1_000_000);
    Ok(BootTime {
        boot_id: boot_id()?,
        ms,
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

// Lowers each limit of this process to at most the given value, keeping a
// lower inherited one.
pub fn limit_resources(limits: &[(Resource, u64)]) -> io::Result<()> {
    for &(resource, limit) in limits {
        let inherited = rustix::process::getrlimit(resource);
        rustix::process::setrlimit(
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
    use std::fs::File;

    use capsid_core::testing::Result;

    use super::*;

    #[test]
    fn test_termination_inspection_failure_does_not_certify_a_live_process_dead() -> Result {
        const CHILD: &str = "CAPSID_TEST_TERMINATION_FD_LIMIT";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe()?)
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
        let mut child = std::process::Command::new("sleep").arg("60").spawn()?;
        let result = (|| -> Result {
            let identity = process_identity(child.id())?;
            let previous = rustix::process::getrlimit(Resource::Nofile);
            rustix::process::setrlimit(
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
                    Err(error)
                        if error.raw_os_error()
                            == Some(rustix::io::Errno::MFILE.raw_os_error()) =>
                    {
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
            rustix::process::setrlimit(Resource::Nofile, previous)?;
            let failed_with_emfile = matches!(
                termination,
                Err(Error::Io(error))
                    if error.raw_os_error() == Some(rustix::io::Errno::MFILE.raw_os_error())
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
