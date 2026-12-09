use capsid_database::{Result, StoreError, target::Target};
use capsid_model::{
    Instance, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    workspace::{
        self, Access, AttachRequest, Attachment, DetachMode, DetachRequest, Execution, Grant,
        Intent, MountState, State, Workspace,
    },
};
use capsid_protocol::{
    path,
    workspace::{MAX_MOUNTS, validate_target},
};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore,
        workspaces::{
            Receipt, accepts_attachment, attachment, attachments, find, insert_attachment,
            insert_receipt, update_attachment,
        },
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

impl ControllerStore {
    pub fn attach_workspace(
        &mut self,
        target: impl Into<Target<WorkspaceId>>,
        input: AttachRequest,
    ) -> Result<Attachment> {
        let target = target.into();
        let tx = self.connection.write()?;
        let value = attach(&tx, self.scope, &target, input)?;
        tx.commit()?;
        Ok(value)
    }

    pub fn detach_workspace(
        &mut self,
        id: WorkspaceAttachmentId,
        input: DetachRequest,
    ) -> Result<Attachment> {
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workspace,
            input.request_id,
            |old: Receipt| match old {
                Receipt::Detach {
                    attachment: old,
                    input: previous,
                } if old == id && previous == input => Some(()),
                _ => None,
            },
        )?;
        if replayed.is_some() {
            return attachment(&tx, self.scope, id);
        }

        let mut value = attachment(&tx, self.scope, id)?;
        match value.intent {
            Intent::Attached => {}
            Intent::Detached {
                mode: DetachMode::Graceful,
                ..
            } if input.mode == DetachMode::Revoke => {}
            Intent::Detached { .. } => {
                return Err(StoreError::conflict(
                    "attachment cleanup was already accepted; reuse its receipt",
                ));
            }
        }

        apply_detach(&mut value, &input);
        insert_receipt(
            &tx,
            self.scope,
            input.request_id,
            &Receipt::Detach {
                attachment: id,
                input,
            },
            workspace::MAX_REQUESTS,
        )?;
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(crate) fn apply_detach(value: &mut Attachment, input: &DetachRequest) {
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

    if input.mode == DetachMode::Revoke || value.execution.mount == MountState::Detached {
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
    scope: Scope,
    target: &Target<WorkspaceId>,
    input: AttachRequest,
) -> Result<Attachment> {
    validate_target(&input.target)?;
    let replayed = receipts::replay(
        connection,
        scope,
        RequestKind::Workspace,
        input.request_id,
        |old: Receipt| match old {
            Receipt::Attach {
                target: previous,
                input: old,
                attachment: id,
            } if target.to_string() == previous && old == input => Some(id),
            _ => None,
        },
    )?;
    if let Some(id) = replayed {
        return attachment(connection, scope, id);
    }

    let workspace = find(connection, scope, target)?;
    if workspace.state != State::Ready {
        return Err(StoreError::conflict("workspace is not ready"));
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
        scope,
        input.request_id,
        &Receipt::Attach {
            target: target.to_string(),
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
    input: &AttachRequest,
) -> Result<Instance> {
    let client: Instance = named::find_named(
        connection,
        Scope::Project(workspace.project),
        &input.instance,
    )?;
    if !accepts_attachment(&client) || client.attempt != input.expected_attempt {
        return Err(StoreError::conflict(
            "workspace attachment requires the current running execution attempt",
        ));
    }

    if client.id == workspace.storage {
        return Err(StoreError::conflict(
            "storage instances cannot consume their own exported workspace",
        ));
    }
    Ok(client)
}

fn check_target(connection: &Connection, client: &Instance, target: &str) -> Result<()> {
    let current = attachments(connection, None, Some(client.id))?;
    let protected: Vec<_> = current
        .iter()
        .filter(|value| value.protects_files())
        .collect();
    if protected.len() >= MAX_MOUNTS
        || protected
            .iter()
            .any(|value| path::overlap(&value.target, target))
    {
        return Err(StoreError::conflict(
            "workspace target overlaps an existing attachment or the guest mount limit is reached",
        ));
    }

    if client
        .spec
        .mounts
        .iter()
        .any(|mount| path::overlap(&mount.target, target))
    {
        return Err(StoreError::conflict(
            "workspace target overlaps a boot-time block volume",
        ));
    }
    Ok(())
}

fn check_single_writer(connection: &Connection, workspace: WorkspaceId) -> Result<()> {
    if attachments(connection, Some(workspace), None)?
        .iter()
        .any(|value| value.access == Access::ReadWrite && value.execution.grant != Grant::Revoked)
    {
        return Err(StoreError::busy(
            "workspace writer is still reserved or awaiting confirmed revocation",
        ));
    }
    Ok(())
}
