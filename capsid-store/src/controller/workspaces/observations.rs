use capsid_database::{Result, StoreError, records};
use capsid_model::{
    AttemptId, InstanceId, RequestId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    workspace::{Access, Attachment, Execution, Grant, Intent, MountState, State, Workspace},
};
use capsid_protocol::reason;
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        instances::find_instance,
        workspaces::{
            accepts_attachment, attachment, attachments, find, update_attachment, update_workspace,
        },
    },
    scope::Scope,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantReport {
    Active,
    Revoked,
}

const TERMINATED_ATTACHMENTS: &str = "
    SELECT record FROM workspace_attachments
    WHERE (instance = ?1 AND attempt = ?2)
    OR (workspace IN (SELECT id FROM workspaces WHERE storage = ?1) AND storage_attempt = ?2)";

fn current_execution(connection: &Connection, value: &Attachment) -> Result<bool> {
    let client = find_instance(connection, value.instance)?;
    Ok(accepts_attachment(&client) && client.attempt == value.execution.attempt)
}

fn current_storage(
    connection: &Connection,
    workspace: &Workspace,
    attempt: AttemptId,
) -> Result<bool> {
    let storage = find_instance(connection, workspace.storage)?;
    Ok(accepts_attachment(&storage) && storage.attempt == attempt)
}

fn storage_attempt(grant: &Grant) -> Option<AttemptId> {
    match grant {
        Grant::Granting { storage_attempt }
        | Grant::Active { storage_attempt }
        | Grant::Revoking { storage_attempt } => Some(*storage_attempt),
        Grant::Reserved | Grant::Revoked => None,
    }
}

impl ControllerStore {
    pub fn observe_workspace_termination(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let values: Vec<Attachment> =
            records::list(&tx, TERMINATED_ATTACHMENTS, params![id, attempt])?;
        for mut value in values {
            let previous = value.clone();
            if value.instance == id && value.execution.attempt == attempt {
                value.execution.mount = MountState::Detached;
                value.execution.grant = match value.execution.grant {
                    Grant::Reserved => Grant::Revoked,
                    Grant::Granting { storage_attempt } | Grant::Active { storage_attempt } => {
                        Grant::Revoking { storage_attempt }
                    }
                    other => other,
                };
            } else if storage_attempt(&value.execution.grant) == Some(attempt) {
                value.execution.grant = Grant::Revoked;
                if value.execution.mount == MountState::Pending {
                    value.execution.mount = MountState::Detached;
                }
            }
            if value != previous {
                value.blocked = value
                    .protects_files()
                    .then(|| "waiting for workspace endpoint reconciliation".into());
                update_attachment(&tx, &value)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn block_workspace_attachment(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        expected: Grant,
        message: String,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        if value.execution.id == grant && value.execution.grant == expected {
            let message: String = reason::truncate(&message);
            if value.blocked.as_ref() != Some(&message) {
                value.blocked = Some(message);
                update_attachment(&tx, &value)?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn block_workspace(
        &mut self,
        id: WorkspaceId,
        expected: &State,
        attempt: AttemptId,
        message: String,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let mut value = find(&tx, Scope::All, id)?;
        if value.state != *expected || find_instance(&tx, value.storage)?.attempt != attempt {
            return Ok(());
        }

        let message: String = reason::truncate(&message);
        if value.blocked.as_ref() != Some(&message) {
            value.blocked = Some(message);
            update_workspace(&tx, &value)?;
        }

        tx.commit()?;
        Ok(())
    }

    pub fn observe_workspace_ready(&mut self, id: WorkspaceId, attempt: AttemptId) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = find(&tx, Scope::All, id)?;
        if value.state != State::Creating || !current_storage(&tx, &value, attempt)? {
            return Ok(false);
        }

        value.state = State::Ready;
        value.blocked = None;
        update_workspace(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn observe_workspace_removed(
        &mut self,
        id: WorkspaceId,
        request: RequestId,
        attempt: AttemptId,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = find(&tx, Scope::All, id)?;
        if value.state != (State::Deleting { request }) || !current_storage(&tx, &value, attempt)? {
            return Ok(false);
        }

        if attachments(&tx, Some(id), None)?
            .iter()
            .any(Attachment::protects_files)
        {
            return Err(StoreError::busy(
                "workspace deletion still has protected references",
            ));
        }

        value.state = State::Removed { request };
        value.blocked = None;
        update_workspace(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn begin_workspace_grant(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        let workspace = find(&tx, Scope::All, value.workspace)?;
        if value.execution.id != grant
            || value.execution.grant != Grant::Reserved
            || value.intent != Intent::Attached
            || !current_execution(&tx, &value)?
            || !current_storage(&tx, &workspace, attempt)?
        {
            return Ok(false);
        }

        value.execution.grant = Grant::Granting {
            storage_attempt: attempt,
        };
        value.blocked = Some("waiting for storage grant confirmation".into());
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn observe_workspace_grant(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
        report: GrantReport,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        if value.execution.id != grant || storage_attempt(&value.execution.grant) != Some(attempt) {
            return Ok(false);
        }

        if report == GrantReport::Revoked {
            value.execution.grant = Grant::Revoked;
            if value.execution.mount == MountState::Pending {
                value.execution.mount = MountState::Detached;
            }
        } else {
            let workspace = find(&tx, Scope::All, value.workspace)?;
            if value.execution.grant
                != (Grant::Granting {
                    storage_attempt: attempt,
                })
                || !current_storage(&tx, &workspace, attempt)?
            {
                return Ok(false);
            }

            value.execution.grant = Grant::Active {
                storage_attempt: attempt,
            };
        }

        value.blocked = if value.protects_files() {
            Some("waiting for guest attachment reconciliation".into())
        } else {
            None
        };
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn begin_workspace_mount(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        if value.execution.id != grant
            || value.intent != Intent::Attached
            || value.execution.mount != MountState::Pending
            || !current_execution(&tx, &value)?
        {
            return Ok(false);
        }

        let Grant::Active { storage_attempt } = value.execution.grant else {
            return Ok(false);
        };
        let workspace = find(&tx, Scope::All, value.workspace)?;
        if !current_storage(&tx, &workspace, storage_attempt)? {
            return Ok(false);
        }

        value.execution.mount = MountState::Mounting;
        value.blocked = Some("waiting for guest mount confirmation".into());
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn observe_workspace_mount(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
        mount: MountState,
        blocked: Option<String>,
    ) -> Result<bool> {
        if blocked.as_ref().is_some_and(|value| value.len() > 1024) {
            return Err(StoreError::conflict(
                "workspace diagnostic exceeds its bound",
            ));
        }

        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        if value.execution.id != grant
            || value.execution.attempt != attempt
            || matches!(mount, MountState::Pending | MountState::Mounting)
        {
            return Ok(false);
        }

        if mount == MountState::Mounted
            && (!matches!(value.execution.grant, Grant::Active { .. })
                || value.execution.mount != MountState::Mounting)
        {
            return Ok(false);
        }

        // A completed unmount is terminal for this execution's mount. A delayed
        // busy or mounted reply cannot undo the cleanup proof.
        if value.execution.mount == MountState::Detached {
            return Ok(false);
        }

        value.execution.mount = mount;
        value.blocked = blocked;
        if value.execution.mount == MountState::Detached
            && matches!(value.intent, Intent::Detached { .. })
        {
            value.execution.grant = match value.execution.grant {
                Grant::Granting { storage_attempt } | Grant::Active { storage_attempt } => {
                    Grant::Revoking { storage_attempt }
                }
                other => other,
            };
        }

        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn begin_workspace_revocation(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        if value.execution.id != grant {
            return Ok(false);
        }

        value.execution.grant = match value.execution.grant {
            Grant::Reserved => Grant::Revoked,
            Grant::Granting { storage_attempt } | Grant::Active { storage_attempt } => {
                Grant::Revoking { storage_attempt }
            }
            Grant::Revoked | Grant::Revoking { .. } => return Ok(false),
        };
        if value.execution.mount == MountState::Pending {
            value.execution.mount = MountState::Detached;
        }

        value.blocked = Some("waiting for storage revocation".into());
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    pub fn renew_workspace_execution(
        &mut self,
        id: WorkspaceAttachmentId,
        previous: WorkspaceGrantId,
        attempt: AttemptId,
    ) -> Result<bool> {
        let tx = self.connection.write()?;
        let mut value = attachment(&tx, self.scope, id)?;
        let client = find_instance(&tx, value.instance)?;
        if value.execution.id != previous
            || value.intent != Intent::Attached
            || value.execution.grant != Grant::Revoked
            || value.execution.mount != MountState::Detached
            || !accepts_attachment(&client)
            || client.attempt != attempt
        {
            return Ok(false);
        }

        if value.access == Access::ReadWrite
            && attachments(&tx, Some(value.workspace), None)?
                .iter()
                .any(|other| {
                    other.id != id
                        && other.access == Access::ReadWrite
                        && other.execution.grant != Grant::Revoked
                })
        {
            return Ok(false);
        }

        value.execution = Execution {
            // A renewed execution never inherits an old storage credential.
            id: WorkspaceGrantId::new(),
            generation: value
                .execution
                .generation
                .checked_add(1)
                .ok_or(StoreError::busy(
                    "workspace grant generations are exhausted",
                ))?,
            attempt,
            grant: Grant::Reserved,
            mount: MountState::Pending,
        };
        value.blocked = Some("waiting for replacement storage grant".into());
        update_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }
}
