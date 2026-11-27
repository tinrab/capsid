use std::{path::Path, time::Duration};

use cell_host::StateLayout;
use cell_model::{DesiredState, Instance, ObservedState, ProcessIdentity};
use cell_protocol::{
    VERSION,
    ports::WORKSPACE_CONTROL,
    workspace::{StorageRequest, StorageResponse},
};
use cell_vmm::Channel;

use crate::{
    error::{Error, Result},
    supervisor::{ProcessState, Snapshot, SupervisorConfig},
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn check_instance(instance: &Instance) -> Result<()> {
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
        || !instance
            .spec
            .mounts
            .iter()
            .any(|mount| mount.target == cell_model::workspace::STORAGE_TARGET && !mount.read_only)
    {
        return Err(Error::denied(
            "workspace storage requires a running execution with its writable /storage volume",
        ));
    }
    Ok(())
}

pub(crate) fn endpoint(root: &Path, instance: &Instance) -> Result<Channel> {
    check_instance(instance)?;
    execution_endpoint(root, instance).map(|(channel, _)| channel)
}

pub(crate) fn execution_endpoint(
    root: &Path,
    instance: &Instance,
) -> Result<(Channel, ProcessIdentity)> {
    let directory = root.attempt(instance.attempt);
    let config: SupervisorConfig = cell_host::read_json(&directory.supervisor())?;
    let snapshot: Snapshot = cell_host::read_json(&directory.status())?;
    let live = match &snapshot.runtime {
        ProcessState::Running { process } => cell_host::process_is_live(process)?,
        _ => false,
    };
    if config.instance != instance.id
        || config.attempt != instance.attempt
        || config.spec != instance.spec
        || config.startup_workspaces != instance.startup_workspaces
        || snapshot.attempt != instance.attempt
        || snapshot.host_boot_id != cell_host::boot_id()?
        || !cell_host::process_is_live(&snapshot.supervisor)?
        || !live
    {
        return Err(Error::busy(
            "workspace storage execution does not have a matching live supervisor and VM",
        ));
    }

    let ProcessState::Running { process } = snapshot.runtime else {
        return Err(Error::internal("workspace endpoint VM is not running"));
    };
    Ok((Channel::of(root, &config.launch()), process))
}

pub(crate) fn exchange(channel: &Channel, request: &StorageRequest) -> Result<StorageResponse> {
    if request.version != VERSION {
        return Err(Error::internal(
            "unsupported workspace storage request version",
        ));
    }

    let mut wire = channel.connect(WORKSPACE_CONTROL, CONNECT_TIMEOUT)?;
    cell_protocol::write_frame(&mut wire, request)?;
    let response: StorageResponse = cell_protocol::read_frame(&mut wire)?;
    validate_response(request, &response)?;
    Ok(response)
}

pub(crate) fn validate_response(
    request: &StorageRequest,
    response: &StorageResponse,
) -> Result<()> {
    if response.version != VERSION || response.storage_attempt != request.storage_attempt {
        return Err(Error::denied(
            "workspace storage response changed protocol or execution identity",
        ));
    }
    Ok(())
}
