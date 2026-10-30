//! A fixed native formatter with parent-death fencing and a durable start gate.

use std::{
    io::{self, Read},
    os::unix::process::CommandExt,
    path::Path,
    process::Command,
};

use crate::{
    disk,
    domain::{AttemptId, DiskStagingId, InstanceId, ProcessIdentity},
    host,
};

/// Internal entrypoint. No arbitrary executable or caller-selected disk path.
pub fn run(
    root: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    staging: DiskStagingId,
    owner: ProcessIdentity,
) -> io::Result<()> {
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    if rustix::process::getppid().map(|pid| pid.as_raw_pid() as u32) != Some(owner.pid)
        || !host::process_is_live(&owner)?
    {
        return Err(io::Error::other(
            "formatter supervisor changed before authorization",
        ));
    }
    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    if token != *b"G" {
        return Err(io::Error::other("invalid formatter authorization"));
    }
    disk::authorize_formatter(root, instance, attempt, &owner)?;
    let path = root
        .join("instances")
        .join(instance.to_string())
        .join(format!("private-{staging}.ext4.tmp"));
    Err(Command::new("mkfs.ext4")
        .args([
            "-q",
            "-F",
            "-E",
            "root_owner=0:0,lazy_itable_init=0,lazy_journal_init=0,nodiscard",
        ])
        .arg(path)
        .exec())
}
