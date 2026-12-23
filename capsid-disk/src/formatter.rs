use std::{io, os::unix::process::CommandExt, process};

use capsid_attempt::{DiskClaimState, Snapshot};
use capsid_core::IgnoreNotFound;
use capsid_error::{Error, Result};
use capsid_host::{ProcessOnBoot, StateRoot};
use capsid_model::{AttemptId, DiskStagingId, InstanceId, ProcessIdentity};

use crate::{
    backing::Ext4,
    record::{Disk, GroupPhase, GroupRecord, Owner, read_group},
};

pub(crate) fn preparation_group(
    root: &StateRoot,
    instance: InstanceId,
    snapshot: &Snapshot,
) -> Result<Option<GroupRecord>> {
    let owner = Owner {
        attempt: snapshot.attempt,
        supervisor: snapshot.supervisor.clone(),
    };
    let Some(group) = read_group(root, &owner).ignore_not_found()? else {
        return Ok(None);
    };
    group.check(&owner, Disk::Instance(instance))?;
    Ok(Some(group))
}

pub fn recover_formatter(
    root: &StateRoot,
    instance: InstanceId,
    snapshot: &Snapshot,
) -> Result<()> {
    let boot = capsid_host::boot_id()?;
    if snapshot.supervisor.boot != boot || snapshot.supervisor.is_live(&boot)? {
        return Ok(());
    }

    if let Some(group) = preparation_group(root, instance, snapshot)?
        && let GroupPhase::Formatting { process } = &group.phase
    {
        capsid_host::terminate_process(process)?;
    }
    Ok(())
}

pub fn preparation_terminated(
    root: &StateRoot,
    instance: InstanceId,
    snapshot: &Snapshot,
) -> Result<bool> {
    if snapshot.supervisor.boot != capsid_host::boot_id()? {
        return Ok(true);
    }

    if capsid_host::process_is_live(&snapshot.supervisor.process)? {
        return Ok(false);
    }

    if let Some(group) = preparation_group(root, instance, snapshot)? {
        return group.available(root);
    }
    Ok(snapshot.disk_claims == DiskClaimState::Unclaimed)
}

fn authorize_formatter(
    root: &StateRoot,
    instance: InstanceId,
    attempt: AttemptId,
    supervisor: &ProcessIdentity,
) -> Result<()> {
    let owner = Owner {
        attempt,
        supervisor: ProcessOnBoot {
            process: supervisor.clone(),
            boot: capsid_host::boot_id()?,
        },
    };
    let group = read_group(root, &owner)?;
    group.check(&owner, Disk::Instance(instance))?;
    let current = capsid_host::process_identity(process::id())?;
    if !matches!(&group.phase, GroupPhase::Formatting { process } if *process == current) {
        return Err(Error::internal(
            "formatter is not authorized by its disk ownership receipt",
        ));
    }
    Ok(())
}

pub fn run_formatter(
    root: &StateRoot,
    instance: InstanceId,
    attempt: AttemptId,
    staging: DiskStagingId,
    owner: ProcessIdentity,
) -> Result<()> {
    if !capsid_host::bind_to_owner(&owner)? {
        return Err(Error::internal(
            "formatter supervisor changed before authorization",
        ));
    }

    if !capsid_host::receive_start_token(&mut io::stdin())? {
        return Err(Error::internal("invalid formatter authorization"));
    }

    authorize_formatter(root, instance, attempt, &owner)?;
    let path = root.instance(instance).private_staging(staging);
    Err(Ext4::root().mkfs(&path).exec().into())
}
