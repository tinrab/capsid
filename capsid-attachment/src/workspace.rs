use capsid_error::{Error, Result};
use capsid_model::{
    AttemptId, DesiredState, Instance, InstanceId, NodeId, ObservedState, WorkspaceAttachmentId,
    WorkspaceGrantId,
    workspace::{self, DetachMode, Grant, Intent, MountState},
};
use capsid_store::ControllerStore;
use serde::{Deserialize, Serialize};

use crate::Target;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    pub instance: InstanceId,
    pub attempt: AttemptId,
    pub attachment: WorkspaceAttachmentId,
    pub grant: WorkspaceGrantId,
}

// Opening a data stream also requires a ready client; checks of a stream that
// is already open do not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Opening,
    Serving,
}

pub fn denied() -> Error {
    Error::denied(
        "workspace data no longer belongs to the authorized client, grant, or storage execution",
    )
}

pub fn authorize(
    store: &ControllerStore,
    source: Source,
    node: Option<NodeId>,
    phase: Phase,
) -> Result<(workspace::Attachment, Instance)> {
    let attachment = store.find_workspace_attachment(source.attachment)?;
    let client = store.find_instance(source.instance)?;
    let workspace = store.find_workspace(attachment.workspace)?;
    let storage = store.find_instance(workspace.storage)?;
    let Grant::Active { storage_attempt } = attachment.execution.grant else {
        return Err(denied());
    };
    if attachment.instance != source.instance
        || attachment.execution.attempt != source.attempt
        || attachment.execution.id != source.grant
        || client.attempt != source.attempt
        || client.worker != node
        || client.desired != DesiredState::Running
        || storage.attempt != storage_attempt
        || !matches!(
            attachment.intent,
            Intent::Attached
                | Intent::Detached {
                    mode: DetachMode::Graceful,
                    ..
                }
        )
        || matches!(
            attachment.execution.mount,
            MountState::Detached | MountState::Failed
        )
        || (phase == Phase::Opening && !workspace::client_ready(&client))
    {
        return Err(denied());
    }

    check_instance(&storage)?;
    Ok((attachment, storage))
}

pub fn check_destination(
    store: &ControllerStore,
    target: &Target,
    id: WorkspaceAttachmentId,
    grant: WorkspaceGrantId,
) -> Result<()> {
    let attachment = store.find_workspace_attachment(id)?;
    let client = store.find_instance(attachment.instance)?;
    let (_, storage) = authorize(
        store,
        Source {
            instance: attachment.instance,
            attempt: attachment.execution.attempt,
            attachment: id,
            grant,
        },
        client.worker,
        Phase::Serving,
    )?;
    if storage.id != target.instance
        || storage.attempt != target.attempt
        || storage.worker != Some(target.node)
    {
        return Err(denied());
    }
    Ok(())
}

pub fn check_instance(instance: &Instance) -> Result<()> {
    if instance.desired != DesiredState::Running
        || !matches!(instance.observed, ObservedState::Running { .. })
        || !instance
            .spec
            .mounts
            .iter()
            .any(|mount| mount.target == workspace::STORAGE_TARGET && !mount.read_only)
    {
        return Err(Error::denied(
            "workspace storage requires a running execution with its writable /storage volume",
        ));
    }
    Ok(())
}
