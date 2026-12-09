use std::{fs, io, sync::OnceLock};

use capsid_core::IgnoreNotFound;
use capsid_model::{
    ProcessIdentity,
    time::{BootId, BootTime},
};
use rustix::process::{Resource, Rlimit};

use crate::error::{Error, Result};

// Fields of /proc/<pid>/stat counted after the command name: the state, then
// the parent's PID; the start time is the 22nd field overall.
const PARENT_FIELD: usize = 1;

const START_TICKS_FIELD: usize = 19;

pub fn boot_id() -> io::Result<BootId> {
    static BOOT_ID: OnceLock<BootId> = OnceLock::new();
    if let Some(boot) = BOOT_ID.get() {
        return Ok(boot.clone());
    }

    let boot = BootId::new(fs::read_to_string("/proc/sys/kernel/random/boot_id")?.trim());
    Ok(BOOT_ID.get_or_init(|| boot).clone())
}

pub fn process_identity(pid: u32) -> Result<ProcessIdentity> {
    inspect_process(pid)?.ok_or_else(|| Error::not_found("process is no longer live"))
}

fn stat_fields(pid: u32) -> Result<Vec<String>> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    Ok(text
        .rsplit_once(')')
        .ok_or_else(|| Error::invalid("invalid /proc stat"))?
        .1
        .split_whitespace()
        .map(str::to_owned)
        .collect())
}

fn stat_number(fields: &[String], index: usize, name: &'static str) -> Result<u64> {
    fields
        .get(index)
        .ok_or_else(|| Error::invalid(name))?
        .parse::<u64>()
        .map_err(|error| Error::invalid(name).with_source(error))
}

pub fn inspect_process(pid: u32) -> Result<Option<ProcessIdentity>> {
    let fields = stat_fields(pid)?;
    if matches!(fields.first().map(String::as_str), Some("Z" | "X")) {
        return Ok(None);
    }

    let start_ticks = stat_number(&fields, START_TICKS_FIELD, "invalid process start time")?;
    Ok(Some(ProcessIdentity { pid, start_ticks }))
}

pub fn parent_pid(pid: u32) -> Result<u32> {
    let parent = stat_number(&stat_fields(pid)?, PARENT_FIELD, "invalid parent process")?;
    Ok(u32::try_from(parent)?)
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
