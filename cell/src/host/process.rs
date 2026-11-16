use std::{
    fs, io,
    sync::OnceLock,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::domain::{ProcessIdentity, restart::BootTime};

pub fn boot_id() -> io::Result<String> {
    static BOOT_ID: OnceLock<String> = OnceLock::new();
    if let Some(boot) = BOOT_ID.get() {
        return Ok(boot.clone());
    }

    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id")?
        .trim()
        .to_owned();
    Ok(BOOT_ID.get_or_init(|| boot).clone())
}

pub fn process_identity(pid: u32) -> io::Result<ProcessIdentity> {
    inspect_process(pid)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "process is no longer live"))
}

pub(crate) fn inspect_process(pid: u32) -> io::Result<Option<ProcessIdentity>> {
    let text = fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let fields = text
        .rsplit_once(')')
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid /proc stat"))?
        .1
        .split_whitespace()
        .collect::<Vec<_>>();
    if matches!(fields.first(), Some(&"Z" | &"X")) {
        return Ok(None);
    }

    let start_ticks = fields
        .get(19)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing process start time"))?
        .parse()
        .map_err(io::Error::other)?;
    Ok(Some(ProcessIdentity { pid, start_ticks }))
}

pub(crate) fn process_is_live(identity: &ProcessIdentity) -> io::Result<bool> {
    match inspect_process(identity.pid) {
        Ok(actual) => Ok(actual.as_ref() == Some(identity)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

pub(crate) fn detach_supervisor_session() -> io::Result<()> {
    // An orphaned process group with a stopped VMM receives kernel SIGHUP.
    // A separate session keeps daemon death from signalling its supervisor.
    rustix::process::setsid()?;
    Ok(())
}

pub fn terminate_process(identity: &ProcessIdentity) -> io::Result<()> {
    let pid = i32::try_from(identity.pid)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "invalid process identity"))?;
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

pub fn unix_millis() -> io::Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_millis(),
    )
    .map_err(io::Error::other)
}

pub(crate) fn boot_time() -> io::Result<BootTime> {
    let now = rustix::time::clock_gettime(rustix::time::ClockId::Boottime);
    let millis = u64::try_from(now.tv_sec)
        .map_err(io::Error::other)?
        .saturating_mul(1000)
        .saturating_add(u64::try_from(now.tv_nsec).map_err(io::Error::other)? / 1_000_000);
    Ok(BootTime {
        boot_id: boot_id()?,
        millis,
    })
}
