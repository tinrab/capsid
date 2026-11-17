use cell_model::{DesiredState, Instance, WorkspaceId};
use cell_protocol::workspace::{MIN_STORAGE_UID, is_storage_uid};
use rusqlite::{Connection, params};

use super::{
    ControllerStore, INSERT_WORKSPACE, Receipt, StoreError, VOLUME_RESERVATIONS, VOLUME_RETAINED,
    conflict, find, find_volume, insert_receipt, receipt, records,
};
use crate::{
    volume::{Filesystem, Volume, VolumeState},
    workspace::{self, State, Workspace},
};

const RESERVE_UIDS: &str = "
    INSERT OR IGNORE INTO workspace_storage_uids (volume, storage, next_uid)
    VALUES (?1, ?2, ?3)";

const WORKSPACE_INODE_OVERHEAD: u64 = 16;

impl ControllerStore {
    pub fn create_workspace(
        &mut self,
        input: workspace::CreateRequest,
    ) -> Result<Workspace, StoreError> {
        cell_model::NAME.validate(&input.name)?;
        input.quota.validate()?;
        let tx = self.connection.write()?;
        if let Some(old) = receipt(&tx, input.request_id)? {
            return match old {
                Receipt::Create {
                    input: previous,
                    workspace,
                } if previous == input => find(&tx, &workspace.to_string()),
                _ => Err(conflict()),
            };
        }

        check_catalogue(&tx, &input.name)?;
        let storage: Instance = records::find_named(&tx, &input.storage)?;
        let volume = storage_volume(&tx, &storage)?;
        check_quota(&tx, &volume, &input.quota)?;
        let uid = allocate_uid(&tx, &volume, &storage)?;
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
        insert_receipt(
            &tx,
            input.request_id,
            &Receipt::Create {
                input,
                workspace: value.id,
            },
            workspace::MAX_NEW_REQUESTS,
        )?;
        tx.execute(
            INSERT_WORKSPACE,
            params![
                value.id,
                value.name,
                value.storage,
                records::encode(&value)?
            ],
        )?;
        tx.commit()?;
        Ok(value)
    }
}

fn check_catalogue(connection: &Connection, name: &str) -> Result<(), StoreError> {
    records::ensure_capacity(
        connection,
        "SELECT COUNT(*) FROM workspaces",
        [],
        workspace::MAX_WORKSPACES as u64,
        StoreError::Busy("workspace catalogue is full, including removal records"),
    )?;
    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM workspaces WHERE name = ?1)",
        [name],
    )? {
        return Err(StoreError::Conflict(
            "workspace name is already in use".into(),
        ));
    }
    Ok(())
}

fn storage_volume(connection: &Connection, storage: &Instance) -> Result<Volume, StoreError> {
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
    let volume = find_volume(connection, &mount.volume.to_string())?;
    if volume.spec.filesystem != Filesystem::Ext4Quota
        || volume.state != VolumeState::Ready
        || volume.worker != storage.worker
    {
        return Err(StoreError::Conflict(
            "storage requires a ready quota volume on its owning worker".into(),
        ));
    }
    Ok(volume)
}

fn check_quota(
    connection: &Connection,
    volume: &Volume,
    quota: &workspace::Quota,
) -> Result<(), StoreError> {
    let (reserved, inodes): (i64, i64) = connection.query_row(
        VOLUME_RESERVATIONS,
        params![volume.id, workspace::METADATA_BYTES as i64],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    // Leave room for the journal, per-workspace server roots, ext4 metadata,
    // and root-reserved blocks. Reserving quotas never overcommits data.
    let reserved =
        u64::try_from(reserved).map_err(|_| StoreError::Corrupt("workspace reservations"))?;
    let inodes =
        u64::try_from(inodes).map_err(|_| StoreError::Corrupt("workspace reservations"))?;
    let capacity = volume.spec.size_mib * 1024 * 1024 * 7 / 10;
    let inode_capacity = volume.spec.size_mib * 1024 * 1024 / 16384 * 7 / 10;
    if reserved.saturating_add(quota.bytes + workspace::METADATA_BYTES) > capacity
        || inodes.saturating_add(quota.inodes + WORKSPACE_INODE_OVERHEAD) > inode_capacity
    {
        return Err(StoreError::Busy(
            "workspace storage quota capacity is exhausted",
        ));
    }
    Ok(())
}

fn allocate_uid(
    connection: &Connection,
    volume: &Volume,
    storage: &Instance,
) -> Result<u32, StoreError> {
    connection.execute(
        RESERVE_UIDS,
        params![volume.id, storage.id, MIN_STORAGE_UID],
    )?;
    let owner: String = connection.query_row(
        "SELECT storage FROM workspace_storage_uids WHERE volume = ?1",
        [volume.id],
        |row| row.get(0),
    )?;
    if owner != storage.id.to_string() {
        if records::exists(connection, VOLUME_RETAINED, [volume.id])? {
            return Err(StoreError::Conflict(
                "backing volume belongs to another workspace storage instance".into(),
            ));
        }

        connection.execute(
            "UPDATE workspace_storage_uids SET storage = ?1 WHERE volume = ?2",
            params![storage.id, volume.id],
        )?;
    }

    let uid: u32 = connection.query_row(
        "SELECT next_uid FROM workspace_storage_uids WHERE volume = ?1",
        [volume.id],
        |row| row.get(0),
    )?;
    if !is_storage_uid(uid) {
        return Err(StoreError::Busy(
            "workspace storage identities are exhausted",
        ));
    }

    let next = uid + 1;
    connection.execute(
        "UPDATE workspace_storage_uids SET next_uid = ?1 WHERE volume = ?2",
        params![next, volume.id],
    )?;
    Ok(uid)
}
