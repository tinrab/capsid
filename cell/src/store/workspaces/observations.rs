//! Compare execution identities before accepting storage or guest observations.
use super::{
    ControllerStore, StoreError, accepts_attachment, attachment, attachments, find, instance, save,
    save_attachment,
};
use crate::{
    domain::{
        AttemptId, InstanceId, RequestId, WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    },
    workspace::{Access, Attachment, Execution, Grant, Intent, MountState, State, Workspace},
};
use rusqlite::{Connection, TransactionBehavior, params};

fn current_execution(connection: &Connection, value: &Attachment) -> Result<bool, StoreError> {
    let client = instance(connection, &value.instance.to_string())?;
    Ok(accepts_attachment(&client) && client.attempt == value.execution.attempt)
}

fn current_storage(
    connection: &Connection,
    workspace: &Workspace,
    attempt: AttemptId,
) -> Result<bool, StoreError> {
    let storage = instance(connection, &workspace.storage.to_string())?;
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
    /// Apply trusted worker proof of VM termination, never application exit alone.
    pub(crate) fn observe_workspace_termination(
        &mut self,
        id: InstanceId,
        attempt: AttemptId,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let records = {
            let mut query = tx.prepare(
                "SELECT record FROM workspace_attachments WHERE
                (instance=?1 AND json_extract(record,'$.execution.attempt')=?2)
                OR (workspace IN (SELECT id FROM workspaces WHERE storage=?1)
                    AND json_extract(record,'$.execution.grant.storage_attempt')=?2)",
            )?;
            query
                .query_map(params![id.to_string(), attempt.to_string()], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<Result<Vec<_>, _>>()?
        };
        for record in records {
            let mut value: Attachment = serde_json::from_str(&record)?;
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
                save_attachment(&tx, &value)?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// A stale RPC failure cannot overwrite a replacement grant's progress.
    pub(crate) fn block_workspace_attachment(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        expected: Grant,
        message: String,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
        if value.execution.id == grant && value.execution.grant == expected {
            let message: String = message.chars().take(256).collect();
            if value.blocked.as_ref() != Some(&message) {
                value.blocked = Some(message);
                save_attachment(&tx, &value)?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    /// Retain a bounded reconciliation failure only for the selected allocation state and boot.
    pub(crate) fn block_workspace(
        &mut self,
        id: WorkspaceId,
        expected: &State,
        attempt: AttemptId,
        message: String,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = find(&tx, &id.to_string())?;
        if value.state != *expected || instance(&tx, &value.storage.to_string())?.attempt != attempt
        {
            return Ok(());
        }
        let message: String = message.chars().take(256).collect();
        if value.blocked.as_ref() != Some(&message) {
            value.blocked = Some(message);
            save(&tx, &value)?;
        }
        tx.commit()?;
        Ok(())
    }
    /// Accept a materialization receipt only from the storage execution that produced it.
    pub fn observe_workspace_ready(
        &mut self,
        id: WorkspaceId,
        attempt: AttemptId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = find(&tx, &id.to_string())?;
        if value.state != State::Creating || !current_storage(&tx, &value, attempt)? {
            return Ok(false);
        }
        value.state = State::Ready;
        value.blocked = None;
        save(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Confirm explicit storage deletion without allowing stale creation receipts to resurrect it.
    pub fn observe_workspace_removed(
        &mut self,
        id: WorkspaceId,
        request: RequestId,
        attempt: AttemptId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = find(&tx, &id.to_string())?;
        if value.state != (State::Deleting { request }) || !current_storage(&tx, &value, attempt)? {
            return Ok(false);
        }
        if attachments(&tx, Some(id), None)?
            .iter()
            .any(Attachment::protects_files)
        {
            return Err(StoreError::Busy(
                "workspace deletion still has protected references",
            ));
        }
        value.state = State::Removed { request };
        value.blocked = None;
        save(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Persist the storage boot before a grant command can have side effects.
    pub fn begin_workspace_grant(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
        let workspace = find(&tx, &value.workspace.to_string())?;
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
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Accept an authenticated storage receipt for the exact grant and storage boot.
    /// `revoked` requires proof that the service rejects future operations and
    /// every old server session has terminated, not a guest unmount observation.
    pub fn observe_workspace_grant(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
        revoked: bool,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
        if value.execution.id != grant || storage_attempt(&value.execution.grant) != Some(attempt) {
            return Ok(false);
        }
        if revoked {
            value.execution.grant = Grant::Revoked;
            if value.execution.mount == MountState::Pending {
                value.execution.mount = MountState::Detached;
            }
        } else {
            let workspace = find(&tx, &value.workspace.to_string())?;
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
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Persist mount dispatch before contacting the guest, so lost replies retain ownership.
    pub fn begin_workspace_mount(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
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
        let workspace = find(&tx, &value.workspace.to_string())?;
        if !current_storage(&tx, &workspace, storage_attempt)? {
            return Ok(false);
        }
        value.execution.mount = MountState::Mounting;
        value.blocked = Some("waiting for guest mount confirmation".into());
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Record guest mount state without releasing a possibly live storage grant.
    pub fn observe_workspace_mount(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
        attempt: AttemptId,
        mount: MountState,
        blocked: Option<String>,
    ) -> Result<bool, StoreError> {
        if blocked.as_ref().is_some_and(|value| value.len() > 1024) {
            return Err(StoreError::Conflict(
                "workspace diagnostic exceeds its bound".into(),
            ));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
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
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Begin revocation while retaining writer admission and the logical mount intent.
    pub fn begin_workspace_revocation(
        &mut self,
        id: WorkspaceAttachmentId,
        grant: WorkspaceGrantId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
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
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }

    /// Recover a logical attachment with a fresh grant only after both old endpoints are released.
    pub fn renew_workspace_execution(
        &mut self,
        id: WorkspaceAttachmentId,
        previous: WorkspaceGrantId,
        attempt: AttemptId,
    ) -> Result<bool, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut value = attachment(&tx, id)?;
        let client = instance(&tx, &value.instance.to_string())?;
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
                .ok_or(StoreError::Busy(
                    "workspace grant generations are exhausted",
                ))?,
            attempt,
            grant: Grant::Reserved,
            mount: MountState::Pending,
        };
        value.blocked = Some("waiting for replacement storage grant".into());
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(true)
    }
}
