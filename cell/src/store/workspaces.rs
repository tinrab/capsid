//! Transactional workspace allocation, attachment intent, and writer reservations.

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        AttemptId, DesiredState, Instance, InstanceId, ObservedState, RequestId, VolumeId,
        WorkspaceAttachmentId, WorkspaceGrantId, WorkspaceId,
    },
    volume::{Filesystem, VolumeState},
    workspace::{self, Access, Attachment, Execution, Grant, Intent, MountState, State, Workspace},
};

use super::{ControllerStore, Resource, StoreError, find_volume};
use std::io::Error;

pub(super) mod declarations;
mod observations;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS workspaces (
            id TEXT PRIMARY KEY, name TEXT UNIQUE, storage TEXT NOT NULL REFERENCES instances(id),
            record TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS workspace_storage ON workspaces(storage);
         CREATE TABLE IF NOT EXISTS workspace_attachments (
            id TEXT PRIMARY KEY, workspace TEXT NOT NULL REFERENCES workspaces(id),
            instance TEXT NOT NULL REFERENCES instances(id), record TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS workspace_attachment_workspace ON workspace_attachments(workspace);
         CREATE INDEX IF NOT EXISTS workspace_attachment_instance ON workspace_attachments(instance);
         CREATE TABLE IF NOT EXISTS workspace_storage_uids (
            volume TEXT PRIMARY KEY REFERENCES volumes(id), storage TEXT NOT NULL REFERENCES instances(id), next_uid INTEGER NOT NULL
         );",
    )?;
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Receipt {
    Create {
        input: workspace::CreateRequest,
        workspace: WorkspaceId,
    },
    Attach {
        target: String,
        input: workspace::AttachRequest,
        attachment: WorkspaceAttachmentId,
    },
    Detach {
        attachment: WorkspaceAttachmentId,
        input: workspace::DetachRequest,
    },
    Remove {
        target: String,
        workspace: WorkspaceId,
    },
}

fn receipt(connection: &Connection, id: RequestId) -> Result<Option<Receipt>, StoreError> {
    connection
        .query_row(
            "SELECT record FROM requests WHERE kind='workspace' AND request=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()
}

fn remember(
    connection: &Connection,
    id: RequestId,
    value: &Receipt,
    cleanup: bool,
) -> Result<(), StoreError> {
    let count: i64 = connection.query_row(
        "SELECT count(*) FROM requests WHERE kind='workspace'",
        [],
        |row| row.get(0),
    )?;
    if count
        >= if cleanup {
            workspace::MAX_REQUESTS as i64
        } else {
            workspace::MAX_NEW_REQUESTS as i64
        }
    {
        return Err(StoreError::Busy("workspace request history is full"));
    }
    connection.execute(
        "INSERT INTO requests(kind,request,record) VALUES('workspace',?1,?2)",
        params![id.to_string(), serde_json::to_string(value)?],
    )?;
    Ok(())
}

fn conflict() -> StoreError {
    StoreError::Conflict("workspace request ID was already used with different input".into())
}

fn instance(connection: &Connection, target: &str) -> Result<Instance, StoreError> {
    connection
        .query_row(
            "SELECT record FROM instances WHERE id=?1 OR name=?1",
            [target],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()?
        .ok_or_else(|| StoreError::not_found(Resource::Instance, target.to_owned()))
}

fn accepts_attachment(value: &Instance) -> bool {
    value.desired == DesiredState::Running
        && !matches!(
            value.observed,
            ObservedState::Stopped { .. }
                | ObservedState::Failed { .. }
                | ObservedState::Deleting
                | ObservedState::Removed
        )
}

pub(super) fn protects_instance(
    connection: &Connection,
    id: InstanceId,
) -> Result<bool, StoreError> {
    Ok(attachments(connection, None, Some(id))?
        .iter()
        .any(Attachment::protects_files))
}

pub(super) fn startup_mounts(
    connection: &Connection,
    id: InstanceId,
) -> Result<Vec<cell_protocol::workspace::RequiredMount>, StoreError> {
    Ok(attachments(connection, None, Some(id))?
        .into_iter()
        .filter(|value| value.intent == Intent::Attached)
        .map(|value| cell_protocol::workspace::RequiredMount {
            attachment: value.id.to_string(),
            target: value.target,
            access: value.access,
        })
        .collect())
}

pub(super) fn references_attempt(
    connection: &Connection,
    attempt: AttemptId,
) -> Result<bool, StoreError> {
    Ok(connection.query_row("SELECT EXISTS(SELECT 1 FROM workspace_attachments WHERE
        (json_extract(record,'$.execution.attempt')=?1 AND json_extract(record,'$.execution.mount.kind')!='detached')
        OR json_extract(record,'$.execution.grant.storage_attempt')=?1)", [attempt.to_string()], |row| row.get(0))?)
}

fn find(connection: &Connection, target: &str) -> Result<Workspace, StoreError> {
    let query = if target.parse::<WorkspaceId>().is_ok() {
        "SELECT record FROM workspaces WHERE id=?1"
    } else {
        "SELECT record FROM workspaces WHERE name=?1"
    };
    connection
        .query_row(query, [target], |row| row.get::<_, String>(0))
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()?
        .ok_or_else(|| StoreError::not_found(Resource::Workspace, target.to_owned()))
}

fn attachment(
    connection: &Connection,
    id: WorkspaceAttachmentId,
) -> Result<Attachment, StoreError> {
    connection
        .query_row(
            "SELECT record FROM workspace_attachments WHERE id=?1",
            [id.to_string()],
            |row| row.get::<_, String>(0),
        )
        .optional()?
        .map(|record| serde_json::from_str(&record).map_err(StoreError::from))
        .transpose()?
        .ok_or_else(|| StoreError::not_found(Resource::Workspace, id.to_string()))
}

fn attachments(
    connection: &Connection,
    workspace: Option<WorkspaceId>,
    owner: Option<InstanceId>,
) -> Result<Vec<Attachment>, StoreError> {
    let mut statement = connection.prepare(
        "SELECT record FROM workspace_attachments WHERE (?1 IS NULL OR
        workspace=?1) AND (?2 IS NULL OR instance=?2) ORDER BY rowid",
    )?;
    let records = statement
        .query_map(
            params![
                workspace.map(|v| v.to_string()),
                owner.map(|v| v.to_string())
            ],
            |row| row.get::<_, String>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    records
        .into_iter()
        .map(|r| serde_json::from_str(&r).map_err(StoreError::from))
        .collect()
}

fn save(connection: &Connection, value: &Workspace) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE workspaces SET name=?1,record=?2 WHERE id=?3",
        params![
            if matches!(value.state, State::Removed { .. }) {
                None
            } else {
                Some(&value.name)
            },
            serde_json::to_string(value)?,
            value.id.to_string()
        ],
    )?;
    Ok(())
}

fn save_attachment(connection: &Connection, value: &Attachment) -> Result<(), StoreError> {
    connection.execute(
        "UPDATE workspace_attachments SET record=?1 WHERE id=?2",
        params![serde_json::to_string(value)?, value.id.to_string()],
    )?;
    Ok(())
}

fn apply_detach(value: &mut Attachment, input: &workspace::DetachRequest) {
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

impl ControllerStore {
    /// Retained workspaces protect their backing disk independently of instance listings.
    pub fn volume_workspaces(&self, volume: VolumeId) -> Result<Vec<WorkspaceId>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT id FROM workspaces WHERE json_extract(record,'$.volume')=?1 AND
            json_extract(record,'$.state.kind')!='removed'",
        )?;
        let rows = statement
            .query_map([volume.to_string()], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|id| {
                id.parse()
                    .map_err(|error| StoreError::Io(Error::other(error)))
            })
            .collect()
    }
    /// Resolve one durable workspace without resolving a mutable storage selector.
    pub fn workspace(&self, target: &str) -> Result<Workspace, StoreError> {
        find(&self.connection, target)
    }

    /// List named workspaces, including pending creation and deletion.
    pub fn workspaces(&self) -> Result<Vec<Workspace>, StoreError> {
        let mut statement = self
            .connection
            .prepare("SELECT record FROM workspaces WHERE name IS NOT NULL ORDER BY rowid")?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|row| serde_json::from_str(&row).map_err(StoreError::from))
            .collect()
    }

    /// Inspect allocation and retained references, including pending cleanup.
    pub fn inspect_workspace(&self, target: &str) -> Result<workspace::Inspection, StoreError> {
        let workspace = self.workspace(target)?;
        let (runs, workloads) = declarations::references(&self.connection, workspace.id)?;
        Ok(workspace::Inspection {
            runs,
            workloads,
            attachments: attachments(&self.connection, Some(workspace.id), None)?,
            workspace,
        })
    }

    /// Pin mutable workspace selectors before image acquisition or creation.
    pub fn resolve_workspaces(
        &self,
        requests: &[workspace::MountRequest],
    ) -> Result<Vec<workspace::Mount>, StoreError> {
        declarations::resolve(&self.connection, requests)
    }

    /// Reserve a workspace name, immutable storage, UID, and quota atomically.
    pub fn create_workspace(
        &mut self,
        input: workspace::CreateRequest,
    ) -> Result<Workspace, StoreError> {
        crate::volume::validate_name(&input.name)
            .map_err(|error| StoreError::Conflict(format!("invalid workspace name: {error}")))?;
        input.quota.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, input.request_id)? {
            return match old {
                Receipt::Create {
                    input: previous,
                    workspace,
                } if previous == input => find(&tx, &workspace.to_string()),
                _ => Err(conflict()),
            };
        }
        let count: i64 = tx.query_row("SELECT count(*) FROM workspaces", [], |row| row.get(0))?;
        if count >= workspace::MAX_WORKSPACES as i64 {
            return Err(StoreError::Busy(
                "workspace catalogue is full, including removal records",
            ));
        }
        if tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM workspaces WHERE name=?1)",
            [&input.name],
            |row| row.get::<_, bool>(0),
        )? {
            return Err(StoreError::Conflict(
                "workspace name is already in use".into(),
            ));
        }
        let storage = instance(&tx, &input.storage)?;
        if storage.desired == DesiredState::Absent || storage.spec.auto_remove {
            return Err(StoreError::Conflict(
                "storage instance must retain its files and cannot be automatically removed".into(),
            ));
        }
        let mount = storage
            .spec
            .mounts
            .iter()
            .find(|mount| mount.target == workspace::STORAGE_TARGET && !mount.read_only)
            .ok_or_else(|| {
                StoreError::Conflict(
                    "storage instance requires a writable quota volume mounted at /storage".into(),
                )
            })?;
        let volume = find_volume(&tx, &mount.volume.to_string())?;
        if volume.spec.filesystem != Filesystem::Ext4Quota
            || volume.state != VolumeState::Ready
            || volume.worker != storage.worker
        {
            return Err(StoreError::Conflict(
                "storage requires a ready quota volume on its owning worker".into(),
            ));
        }
        let (reserved, inodes): (i64,i64) = tx.query_row("SELECT
            COALESCE(sum(json_extract(record,'$.quota.bytes')+?2),0),COALESCE(sum(json_extract(record,'$.quota.inodes')+16),0)
            FROM workspaces WHERE json_extract(record,'$.volume')=?1 AND
            json_extract(record,'$.state.kind')!='removed'", params![volume.id.to_string(), workspace::METADATA_BYTES as i64], |row| Ok((row.get(0)?,row.get(1)?)))?;
        // Leave room for the journal, per-workspace server roots, ext4 metadata,
        // and root-reserved blocks. Reserving quotas never overcommits data.
        let reserved = u64::try_from(reserved).map_err(Error::other)?;
        let inodes = u64::try_from(inodes).map_err(Error::other)?;
        let capacity = volume.spec.size_mib * 1024 * 1024 * 7 / 10;
        let inode_capacity = volume.spec.size_mib * 1024 * 1024 / 16384 * 7 / 10;
        if reserved.saturating_add(input.quota.bytes + workspace::METADATA_BYTES) > capacity
            || inodes.saturating_add(input.quota.inodes + 16) > inode_capacity
        {
            return Err(StoreError::Busy(
                "workspace storage quota capacity is exhausted",
            ));
        }
        tx.execute(
            "INSERT OR IGNORE INTO workspace_storage_uids(volume,storage,next_uid)
                VALUES(?1,?2,1000000)",
            params![volume.id.to_string(), storage.id.to_string()],
        )?;
        let owner: String = tx.query_row(
            "SELECT storage FROM workspace_storage_uids WHERE volume=?1",
            [volume.id.to_string()],
            |row| row.get(0),
        )?;
        if owner != storage.id.to_string() {
            let retained: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM workspaces WHERE
                json_extract(record,'$.volume')=?1 AND
                json_extract(record,'$.state.kind')!='removed')",
                [volume.id.to_string()],
                |row| row.get(0),
            )?;
            if retained {
                return Err(StoreError::Conflict(
                    "backing volume belongs to another workspace storage instance".into(),
                ));
            }
            tx.execute(
                "UPDATE workspace_storage_uids SET storage=?1 WHERE volume=?2",
                params![storage.id.to_string(), volume.id.to_string()],
            )?;
        }
        let uid: u32 = tx.query_row(
            "SELECT next_uid FROM workspace_storage_uids WHERE volume=?1",
            [volume.id.to_string()],
            |row| row.get(0),
        )?;
        let next = uid
            .checked_add(1)
            .filter(|next| *next < u32::MAX)
            .ok_or(StoreError::Busy(
                "workspace storage identities are exhausted",
            ))?;
        tx.execute(
            "UPDATE workspace_storage_uids SET next_uid=?1 WHERE volume=?2",
            params![next, volume.id.to_string()],
        )?;
        let value = Workspace {
            id: WorkspaceId::new(),
            creation_request: input.request_id,
            name: input.name.clone(),
            storage: storage.id,
            volume: volume.id,
            uid,
            quota: input.quota,
            state: State::Creating,
            blocked: Some("waiting for storage materialization".into()),
        };
        remember(
            &tx,
            input.request_id,
            &Receipt::Create {
                input,
                workspace: value.id,
            },
            false,
        )?;
        tx.execute(
            "INSERT INTO workspaces(id,name,storage,record) VALUES(?1,?2,?3,?4)",
            params![
                value.id.to_string(),
                value.name,
                value.storage.to_string(),
                serde_json::to_string(&value)?
            ],
        )?;
        tx.commit()?;
        Ok(value)
    }

    /// Inspect one logical attachment and its current execution grant.
    pub fn workspace_attachment(
        &self,
        id: WorkspaceAttachmentId,
    ) -> Result<Attachment, StoreError> {
        attachment(&self.connection, id)
    }

    /// Live logical intent and unfinished endpoint cleanup, excluding released tombstones.
    pub(crate) fn reconciling_workspace_attachments(&self) -> Result<Vec<Attachment>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT record FROM workspace_attachments
            WHERE json_extract(record,'$.intent.kind')='attached'
               OR json_extract(record,'$.execution.grant.kind')!='revoked'
               OR json_extract(record,'$.execution.mount.kind')!='detached' ORDER BY rowid",
        )?;
        statement
            .query_map([], |row| row.get::<_, String>(0))?
            .map(|row| Ok(serde_json::from_str(&row?)?))
            .collect()
    }

    /// Reserve a logical target and one writer before contacting either guest.
    pub fn attach_workspace(
        &mut self,
        target: &str,
        input: workspace::AttachRequest,
    ) -> Result<Attachment, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let value = attach(&tx, target, input)?;
        tx.commit()?;
        Ok(value)
    }

    /// Accept cleanup without treating an unmount report as storage revocation.
    pub fn detach_workspace(
        &mut self,
        id: WorkspaceAttachmentId,
        input: workspace::DetachRequest,
    ) -> Result<Attachment, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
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
        remember(
            &tx,
            input.request_id,
            &Receipt::Detach {
                attachment: id,
                input,
            },
            true,
        )?;
        save_attachment(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }

    /// Accept explicit deletion only after every grant and mount reference is gone.
    pub fn remove_workspace(
        &mut self,
        target: &str,
        request: RequestId,
    ) -> Result<Workspace, StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(old) = receipt(&tx, request)? {
            return match old {
                Receipt::Remove {
                    target: previous,
                    workspace,
                } if previous == target => find(&tx, &workspace.to_string()),
                _ => Err(conflict()),
            };
        }
        let mut value = find(&tx, target)?;
        if matches!(value.state, State::Deleting { .. } | State::Removed { .. }) {
            return Err(StoreError::Conflict(
                "workspace removal was already accepted; reuse its receipt".into(),
            ));
        }
        if attachments(&tx, Some(value.id), None)?
            .iter()
            .any(Attachment::protects_files)
        {
            return Err(StoreError::Busy(
                "workspace still has protected attachment references",
            ));
        }
        value.state = State::Deleting { request };
        let (runs, workloads) = declarations::references(&tx, value.id)?;
        if !runs.is_empty() || !workloads.is_empty() {
            return Err(StoreError::Busy(
                "workspace is pinned by pending runs or retained workload declarations",
            ));
        }
        value.blocked = Some("waiting for storage deletion".into());
        remember(
            &tx,
            request,
            &Receipt::Remove {
                target: target.to_owned(),
                workspace: value.id,
            },
            true,
        )?;
        save(&tx, &value)?;
        tx.commit()?;
        Ok(value)
    }
}

pub(super) fn attach(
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
    let client = instance(connection, &input.instance)?;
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
    let current = attachments(connection, None, Some(client.id))?;
    let protected: Vec<_> = current
        .iter()
        .filter(|value| value.protects_files())
        .collect();
    if protected.len() >= cell_protocol::workspace::MAX_MOUNTS
        || protected
            .iter()
            .any(|value| cell_protocol::workspace::targets_overlap(&value.target, &input.target))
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
        .any(|mount| cell_protocol::workspace::targets_overlap(&mount.target, &input.target))
    {
        return Err(StoreError::Conflict(
            "workspace target overlaps a boot-time block volume".into(),
        ));
    }
    if input.access == Access::ReadWrite
        && attachments(connection, Some(workspace.id), None)?
            .iter()
            .any(|value| {
                value.access == Access::ReadWrite && value.execution.grant != Grant::Revoked
            })
    {
        return Err(StoreError::Busy(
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
    remember(
        connection,
        input.request_id,
        &Receipt::Attach {
            target: target.to_owned(),
            input,
            attachment: value.id,
        },
        false,
    )?;
    connection.execute(
        "INSERT INTO workspace_attachments(id,workspace,instance,record) VALUES(?1,?2,?3,?4)",
        params![
            value.id.to_string(),
            value.workspace.to_string(),
            value.instance.to_string(),
            serde_json::to_string(&value)?
        ],
    )?;
    Ok(value)
}

pub(super) fn instance_removing(
    connection: &Connection,
    owner: InstanceId,
) -> Result<(), StoreError> {
    let protected: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM workspaces WHERE storage=?1 AND
        json_extract(record,'$.state.kind')!='removed')",
        [owner.to_string()],
        |row| row.get(0),
    )?;
    if protected {
        return Err(StoreError::Busy(
            "storage instance retains workspaces; delete them before removing storage",
        ));
    }
    for mut value in attachments(connection, None, Some(owner))? {
        if matches!(
            value.intent,
            Intent::Detached {
                mode: workspace::DetachMode::Revoke,
                ..
            }
        ) {
            continue;
        }
        let input = workspace::DetachRequest {
            request_id: RequestId::new(),
            mode: workspace::DetachMode::Revoke,
        };
        apply_detach(&mut value, &input);
        remember(
            connection,
            input.request_id,
            &Receipt::Detach {
                attachment: value.id,
                input,
            },
            true,
        )?;
        save_attachment(connection, &value)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
