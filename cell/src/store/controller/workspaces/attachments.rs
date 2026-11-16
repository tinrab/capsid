use rusqlite::Connection;

use super::{
    ControllerStore, Receipt, StoreError, accepts_attachment, attachment, attachments, conflict,
    find, insert_attachment, insert_receipt, receipt, records, save_attachment,
};
use crate::{
    domain::{Instance, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId},
    workspace::{self, Access, Attachment, Execution, Grant, Intent, MountState, State, Workspace},
};

impl ControllerStore {
    pub fn attach_workspace(
        &mut self,
        target: &str,
        input: workspace::AttachRequest,
    ) -> Result<Attachment, StoreError> {
        let tx = self.connection.write()?;
        let value = attach(&tx, target, input)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn detach_workspace(
        &mut self,
        id: WorkspaceAttachmentId,
        input: workspace::DetachRequest,
    ) -> Result<Attachment, StoreError> {
        let tx = self.connection.write()?;
        if let Some(old) = receipt(&tx, input.request_id)? {
            return match old {
                Receipt::Detach {
                    attachment: old,
                    input: previous,
                } if old == id && previous == input => attachment(&tx, id),
                _ => Err(conflict()),
            };
        }

        let mut value = attachment(&tx, id)?;
        match value.intent {
            Intent::Attached => {}
            Intent::Detached {
                mode: workspace::DetachMode::Graceful,
                ..
            } if input.mode == workspace::DetachMode::Revoke => {}
            _ => {
                return Err(StoreError::Conflict(
                    "attachment cleanup was already accepted; reuse its receipt".into(),
                ));
            }
        }

        apply_detach(&mut value, &input);
        insert_receipt(
            &tx,
            input.request_id,
            &Receipt::Detach {
                attachment: id,
                input,
            },
            workspace::MAX_REQUESTS,
        )?;
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(crate) fn apply_detach(value: &mut Attachment, input: &workspace::DetachRequest) {
    value.intent = Intent::Detached {
        request: input.request_id,
        mode: input.mode,
    };
    if value.execution.grant == Grant::Reserved {
        value.execution.grant = Grant::Revoked;
        value.execution.mount = MountState::Detached;
    } else if value.execution.mount == MountState::Pending {
        value.execution.mount = MountState::Detached;
    }

    if input.mode == workspace::DetachMode::Revoke || value.execution.mount == MountState::Detached
    {
        value.execution.grant = match value.execution.grant {
            Grant::Granting { storage_attempt } | Grant::Active { storage_attempt } => {
                Grant::Revoking { storage_attempt }
            }
            other => other,
        };
    }

    value.blocked = if value.protects_files() {
        Some("waiting for workspace cleanup".into())
    } else {
        None
    };
}

pub(crate) fn attach(
    connection: &Connection,
    target: &str,
    input: workspace::AttachRequest,
) -> Result<Attachment, StoreError> {
    cell_protocol::workspace::validate_target(&input.target)?;
    if let Some(old) = receipt(connection, input.request_id)? {
        return match old {
            Receipt::Attach {
                target: previous,
                input: old,
                attachment: id,
            } if previous == target && old == input => attachment(connection, id),
            _ => Err(conflict()),
        };
    }

    let workspace = find(connection, target)?;
    if workspace.state != State::Ready {
        return Err(StoreError::Conflict("workspace is not ready".into()));
    }

    let client = attaching_client(connection, &workspace, &input)?;
    check_target(connection, &client, &input.target)?;
    if input.access == Access::ReadWrite {
        check_single_writer(connection, workspace.id)?;
    }

    let value = Attachment {
        id: WorkspaceAttachmentId::new(),
        creation_request: input.request_id,
        workspace: workspace.id,
        instance: client.id,
        creation_attempt: input.expected_attempt,
        target: input.target.clone(),
        access: input.access,
        intent: Intent::Attached,
        execution: Execution {
            id: WorkspaceGrantId::new(),
            generation: 1,
            attempt: input.expected_attempt,
            grant: Grant::Reserved,
            mount: MountState::Pending,
        },
        blocked: Some("waiting for storage grant".into()),
    };
    insert_receipt(
        connection,
        input.request_id,
        &Receipt::Attach {
            target: target.to_owned(),
            input,
            attachment: value.id,
        },
        workspace::MAX_NEW_REQUESTS,
    )?;
    insert_attachment(connection, &value)?;
    Ok(value)
}

fn attaching_client(
    connection: &Connection,
    workspace: &Workspace,
    input: &workspace::AttachRequest,
) -> Result<Instance, StoreError> {
    let client: Instance = records::find_named(connection, &input.instance)?;
    if !accepts_attachment(&client) || client.attempt != input.expected_attempt {
        return Err(StoreError::Conflict(
            "workspace attachment requires the current running execution attempt".into(),
        ));
    }

    if client.id == workspace.storage {
        return Err(StoreError::Conflict(
            "storage instances cannot consume their own exported workspace".into(),
        ));
    }
    Ok(client)
}

fn check_target(
    connection: &Connection,
    client: &Instance,
    target: &str,
) -> Result<(), StoreError> {
    let current = attachments(connection, None, Some(client.id))?;
    let protected: Vec<_> = current
        .iter()
        .filter(|value| value.protects_files())
        .collect();
    if protected.len() >= cell_protocol::workspace::MAX_MOUNTS
        || protected
            .iter()
            .any(|value| cell_protocol::workspace::targets_overlap(&value.target, target))
    {
        return Err(StoreError::Conflict(
            "workspace target overlaps an existing attachment or the guest mount limit is reached"
                .into(),
        ));
    }

    if client
        .spec
        .mounts
        .iter()
        .any(|mount| cell_protocol::workspace::targets_overlap(&mount.target, target))
    {
        return Err(StoreError::Conflict(
            "workspace target overlaps a boot-time block volume".into(),
        ));
    }
    Ok(())
}

fn check_single_writer(connection: &Connection, workspace: WorkspaceId) -> Result<(), StoreError> {
    if attachments(connection, Some(workspace), None)?
        .iter()
        .any(|value| value.access == Access::ReadWrite && value.execution.grant != Grant::Revoked)
    {
        return Err(StoreError::Busy(
            "workspace writer is still reserved or awaiting confirmed revocation",
        ));
    }
    Ok(())
}
