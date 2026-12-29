use std::time::Duration;

use capsid_attachment::workspace::check_instance;
use capsid_attempt::{ProcessState, Snapshot, SupervisorConfig};
use capsid_error::{Error, Result};
use capsid_host::StateRoot;
use capsid_model::{Instance, ProcessIdentity};
use capsid_protocol::{
    VERSION,
    ports::WORKSPACE_CONTROL,
    workspace::{StorageRequest, StorageResponse},
};
use capsid_runtime::Channel;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub fn endpoint(root: &StateRoot, instance: &Instance) -> Result<Channel> {
    check_instance(instance)?;
    execution_endpoint(root, instance).map(|(channel, _)| channel)
}

pub fn execution_endpoint(
    root: &StateRoot,
    instance: &Instance,
) -> Result<(Channel, ProcessIdentity)> {
    let unavailable = || {
        Error::busy("workspace storage execution does not have a matching live supervisor and VM")
    };
    let config = SupervisorConfig::load(root, instance.attempt)?;
    let snapshot = Snapshot::load(root, instance.attempt)?.ok_or_else(unavailable)?;
    if config.instance != instance.id
        || config.spec != instance.spec
        || config.startup_workspaces != instance.startup_workspaces
        || !snapshot.supervisor.is_live(&capsid_host::boot_id()?)?
        || !snapshot.runtime.is_live()?
    {
        return Err(unavailable());
    }

    let ProcessState::Running { process } = snapshot.runtime else {
        return Err(unavailable());
    };
    Ok((Channel::of(root, &config.launch()), process))
}

pub fn exchange(channel: &Channel, request: &StorageRequest) -> Result<StorageResponse> {
    if request.version != VERSION {
        return Err(Error::internal(
            "unsupported workspace storage request version",
        ));
    }

    let mut wire = channel.connect(WORKSPACE_CONTROL, CONNECT_TIMEOUT)?;
    capsid_protocol::write_frame(&mut wire, request)?;
    let response: StorageResponse = capsid_protocol::read_frame(&mut wire)?;
    validate_response(request, &response)?;
    Ok(response)
}

pub fn validate_response(request: &StorageRequest, response: &StorageResponse) -> Result<()> {
    if response.version != VERSION || response.storage_attempt != request.storage_attempt {
        return Err(Error::denied(
            "workspace storage response changed protocol or execution identity",
        ));
    }
    Ok(())
}
