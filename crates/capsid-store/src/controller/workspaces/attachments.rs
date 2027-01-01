use capsid_database::{Result, StoreError, target::Target};
use capsid_model::{
    Instance, Valid, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    time::UnixMillis,
    workspace::{
        self, Access, AttachRequest, Attachment, DetachMode, DetachRequest, Execution, Grant,
        Intent, MountState, Workspace,
    },
};
use capsid_protocol::{path, workspace::MAX_MOUNTS};
use rusqlite::Connection;

use crate::{
    controller::{
        ControllerStore,
        workspaces::{
            Receipt, accepts_attachment, find_attachment, find_ready, insert_attachment,
            insert_receipt, list_attachments, update_attachment,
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
        input: Valid<AttachRequest>,
        now: UnixMillis,
    ) -> Result<Attachment> {
        let target = target.into();
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workspace,
            input.request_id,
            |old: Receipt| match old {
                Receipt::Attach {
                    target: original,
                    input: previous,
                    workspace,
                    attachment,
                } if target.matches(&workspace, &original) && previous == *input => {
                    Some(attachment)
                }
                _ => None,
            },
        )?;
        if let Some(id) = replayed {
            return find_attachment(&tx, self.scope, id);
        }

        let workspace = find_ready(&tx, self.scope, &target)?;
        let value = attach(&tx, &workspace, &input)?;
        insert_receipt(
            &tx,
            self.scope,
            input.request_id,
            &Receipt::Attach {
                target: target.to_string(),
                input: input.into_inner(),
                workspace: workspace.id,
                attachment: value.id,
            },
            workspace::MAX_NEW_REQUESTS,
            now,
        )?;
        tx.commit()?;
        Ok(value)
    }

    pub fn detach_workspace(
        &mut self,
        id: WorkspaceAttachmentId,
        input: DetachRequest,
        now: UnixMillis,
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
            return find_attachment(&tx, self.scope, id);
        }

        let mut value = find_attachment(&tx, self.scope, id)?;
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
            now,
        )?;
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(crate) fn apply_detach(value: &mut Attachment, input: &DetachRequest) {
    value.intent = Intent::Detached {
        request_id: input.request_id,
        mode: input.mode,
    };
    if value.execution.grant == Grant::Reserved || value.execution.mount == MountState::Pending {
        value.execution.mount = MountState::Detached;
    }

    if input.mode == DetachMode::Revoke || value.execution.mount == MountState::Detached {
        value.execution.grant = value.execution.grant.revoke();
    }

    value.blocked = if value.protects_files() {
        Some("waiting for workspace cleanup".into())
    } else {
        None
    };
}

pub(crate) fn attach(
    connection: &Connection,
    workspace: &Workspace,
    input: &AttachRequest,
) -> Result<Attachment> {
    let client = attaching_client(connection, workspace, input)?;
    check_target(connection, &client, &input.target)?;
    if input.access == Access::ReadWrite && has_writer(connection, workspace.id)? {
        return Err(StoreError::busy(
            "workspace writer is still reserved or awaiting confirmed revocation",
        ));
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
    let current = list_attachments(connection, None, Some(client.id))?;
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

// Whether an execution may still write to the workspace.
pub(crate) fn has_writer(connection: &Connection, workspace: WorkspaceId) -> Result<bool> {
    let current = list_attachments(connection, Some(workspace), None)?;
    Ok(current
        .iter()
        .any(|value| value.access == Access::ReadWrite && value.execution.grant != Grant::Revoked))
}
