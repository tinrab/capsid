//! Fixed, execution-scoped RPCs to a trusted storage application.

use std::{
    io,
    path::{Path, PathBuf},
    time::Duration,
};

use cell_protocol::workspace::{CONTROL_PORT, StorageRequest, StorageResponse, VERSION};

use crate::{
    domain::{DesiredState, Instance, ObservedState, ProcessIdentity},
    host,
    supervisor::{Snapshot, SupervisorConfig, VmmState},
};

pub(crate) fn check_instance(instance: &Instance) -> io::Result<()> {
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
        || !instance
            .spec
            .mounts
            .iter()
            .any(|mount| mount.target == super::STORAGE_TARGET && !mount.read_only)
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace storage requires a running execution with its writable /storage volume",
        ));
    }
    Ok(())
}

pub(crate) fn endpoint(root: &Path, instance: &Instance) -> io::Result<PathBuf> {
    check_instance(instance)?;
    execution_endpoint(root, instance).map(|(socket, _)| socket)
}

pub(crate) fn execution_endpoint(
    root: &Path,
    instance: &Instance,
) -> io::Result<(PathBuf, ProcessIdentity)> {
    let directory = root.join("attempts").join(instance.attempt.to_string());
    let config: SupervisorConfig = host::read_json(&directory.join("supervisor.json"))?;
    let snapshot: Snapshot = host::read_json(&directory.join("status.json"))?;
    let live = match &snapshot.vmm {
        VmmState::Running { process } => host::process_is_live(process)?,
        _ => false,
    };
    if config.instance != instance.id
        || config.attempt != instance.attempt
        || config.spec != instance.spec
        || config.startup_workspaces != instance.startup_workspaces
        || snapshot.attempt != instance.attempt
        || snapshot.host_boot_id != host::boot_id()?
        || !host::process_is_live(&snapshot.supervisor)?
        || !live
    {
        return Err(io::Error::new(
            io::ErrorKind::NotConnected,
            "workspace storage execution does not have a matching live supervisor and VM",
        ));
    }
    let VmmState::Running { process } = snapshot.vmm else {
        return Err(io::Error::other("workspace endpoint VM is not running"));
    };
    Ok((
        crate::supervisor::vm_root(root, &config).join("vsock.sock"),
        process,
    ))
}

pub(crate) fn exchange(socket: &Path, request: &StorageRequest) -> io::Result<StorageResponse> {
    if request.version != VERSION {
        return Err(io::Error::other(
            "unsupported workspace storage request version",
        ));
    }
    let mut wire = host::connect_vsock(socket, CONTROL_PORT, Duration::from_secs(3))?;
    cell_protocol::write_frame(&mut wire, request)?;
    let response: StorageResponse = cell_protocol::read_frame(&mut wire)?;
    validate_response(request, &response)?;
    Ok(response)
}

pub(crate) fn validate_response(
    request: &StorageRequest,
    response: &StorageResponse,
) -> io::Result<()> {
    if response.version != VERSION || response.storage_attempt != request.storage_attempt {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "workspace storage response changed protocol or execution identity",
        ));
    }
    Ok(())
}
