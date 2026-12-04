use std::{
    io::{self, Read},
    os::unix::process::CommandExt,
    path::Path,
};

use capsid_host::IgnoreNotFound;
use capsid_model::{AttemptId, DiskStagingId, InstanceId, ProcessIdentity, versions};

use super::{Disk, Ext4, GroupPhase, GroupRecord, Owner, read_group};
use capsid_error::{Error, Result};
use crate::supervisor;

pub(crate) fn preparation_group(
    root: &Path,
    instance: InstanceId,
    snapshot: &capsid_attempt::Snapshot,
) -> Result<Option<GroupRecord>> {
    let owner = Owner {
        attempt: snapshot.attempt,
        host_boot_id: snapshot.host_boot_id.clone(),
        supervisor: snapshot.supervisor.clone(),
    };
    let Some(group) = read_group(root, &owner).ignore_not_found()? else {
        return Ok(None);
    };
    if group.version != versions::STATE_RECORD
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
    {
        return Err(Error::internal(
            "application disk ownership identity mismatch",
        ));
    }
    Ok(Some(group))
}

pub(crate) fn recover_formatter(
    root: &Path,
    instance: InstanceId,
    snapshot: &capsid_attempt::Snapshot,
) -> Result<()> {
    if snapshot.host_boot_id != capsid_host::boot_id()?
        || capsid_host::process_is_live(&snapshot.supervisor)?
    {
        return Ok(());
    }

    if let Some(group) = preparation_group(root, instance, snapshot)?
        && let GroupPhase::Formatting { process } = &group.phase
    {
        capsid_host::terminate_process(process)?;
    }
    Ok(())
}

pub(crate) fn preparation_terminated(
    root: &Path,
    instance: InstanceId,
    snapshot: &capsid_attempt::Snapshot,
) -> Result<bool> {
    if snapshot.host_boot_id != capsid_host::boot_id()? {
        return Ok(true);
    }

    if capsid_host::process_is_live(&snapshot.supervisor)? {
        return Ok(false);
    }

    if let Some(group) = preparation_group(root, instance, snapshot)? {
        return group.available(root);
    }
    Ok(snapshot.disk_claims == capsid_attempt::DiskClaimState::Unclaimed)
}

fn authorize_formatter(
    root: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    supervisor: &ProcessIdentity,
) -> Result<()> {
    let owner = Owner {
        attempt,
        host_boot_id: capsid_host::boot_id()?,
        supervisor: supervisor.clone(),
    };
    let group = read_group(root, &owner)?;
    if group.version != versions::STATE_RECORD
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
        || !matches!(&group.phase, GroupPhase::Formatting { process } if *process == capsid_host::process_identity(std::process::id())?)
    {
        return Err(Error::internal(
            "formatter is not authorized by its disk ownership receipt",
        ));
    }
    Ok(())
}

pub(crate) fn run(
    root: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    staging: DiskStagingId,
    owner: ProcessIdentity,
) -> Result<()> {
    rustix::process::set_parent_process_death_signal(Some(rustix::process::Signal::KILL))?;
    if rustix::process::getppid().map(|pid| pid.as_raw_pid() as u32) != Some(owner.pid)
        || !capsid_host::process_is_live(&owner)?
    {
        return Err(Error::internal(
            "formatter supervisor changed before authorization",
        ));
    }

    let mut token = [0];
    io::stdin().read_exact(&mut token)?;
    if token != *b"G" {
        return Err(Error::internal("invalid formatter authorization"));
    }

    authorize_formatter(root, instance, attempt, &owner)?;
    let path = root
        .join("instances")
        .join(instance.to_string())
        .join(format!("private-{staging}.ext4.tmp"));
    Err(Ext4::root().mkfs(&path).exec().into())
}
