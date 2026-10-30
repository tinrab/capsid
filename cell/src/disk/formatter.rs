//! Formatter ownership proof for application disk preparation.

use super::{Disk, GroupPhase, GroupRecord, Owner, read_group};
use crate::{
    domain::{AttemptId, InstanceId, ProcessIdentity},
    host, supervisor, versions,
};
use std::{io, path::Path};

pub(super) fn preparation_group(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<Option<GroupRecord>> {
    let owner = Owner {
        attempt: snapshot.attempt,
        host_boot_id: snapshot.host_boot_id.clone(),
        supervisor: snapshot.supervisor.clone(),
    };
    let group = match read_group(root, &owner) {
        Ok(group) => group,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error),
    };
    if group.version != versions::STATE
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
    {
        return Err(io::Error::other(
            "application disk ownership identity mismatch",
        ));
    }
    Ok(Some(group))
}

/// Inspect the final sole-writer receipt after supervisor death and terminate
/// its recorded formatter. An unobserved spawn remains uncertain.
pub(crate) fn recover_formatter(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<()> {
    if snapshot.host_boot_id != host::boot_id()? || host::process_is_live(&snapshot.supervisor)? {
        return Ok(());
    }
    if let Some(group) = preparation_group(root, instance, snapshot)?
        && let GroupPhase::Formatting { process } = &group.phase
    {
        host::terminate_process(process)?;
    }
    Ok(())
}

pub(crate) fn preparation_terminated(
    root: &Path,
    instance: InstanceId,
    snapshot: &supervisor::Snapshot,
) -> io::Result<bool> {
    if snapshot.host_boot_id != host::boot_id()? {
        return Ok(true);
    }
    if host::process_is_live(&snapshot.supervisor)? {
        return Ok(false);
    }
    if let Some(group) = preparation_group(root, instance, snapshot)? {
        return group.available(root);
    }
    Ok(snapshot.disk_claims == supervisor::DiskClaimState::Unclaimed)
}

pub(crate) fn authorize_formatter(
    root: &Path,
    instance: InstanceId,
    attempt: AttemptId,
    supervisor: &ProcessIdentity,
) -> io::Result<()> {
    let owner = Owner {
        attempt,
        host_boot_id: host::boot_id()?,
        supervisor: supervisor.clone(),
    };
    let group = read_group(root, &owner)?;
    if group.version != versions::STATE
        || group.owner != owner
        || !group.disks.contains(&Disk::Instance(instance))
        || !matches!(&group.phase, GroupPhase::Formatting { process } if *process == host::process_identity(std::process::id())?)
    {
        return Err(io::Error::other(
            "formatter is not authorized by its disk ownership receipt",
        ));
    }
    Ok(())
}
