use capsid_core::units::mib;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, ProjectId, WorkspaceId,
    project::Limit,
    volume::{self, Filesystem, Volume},
    workspace::{self, CreateRequest, Quota, State, Workspace},
};
use capsid_protocol::workspace::{MIN_STORAGE_UID, is_storage_uid};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        projects::quota,
        volumes::find_volume,
        workspaces::{
            INSERT_WORKSPACE, Receipt, VOLUME_RESERVATIONS, VOLUME_RETAINED, find, insert_receipt,
        },
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const RESERVE_UIDS: &str = "
    INSERT OR IGNORE INTO workspace_storage_uids (volume, storage, next_uid)
    VALUES (?1, ?2, ?3)";

const WORKSPACE_INODE_OVERHEAD: u64 = 16;

impl ControllerStore {
    pub fn create_workspace(&mut self, input: CreateRequest) -> Result<Workspace> {
        input.quota.validate()?;
        let tx = self.connection.write()?;
        let replayed = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Workspace,
            input.request_id,
            |old: Receipt| match old {
                Receipt::Create {
                    input: previous,
                    workspace,
                } if previous == input => Some(workspace),
                _ => None,
            },
        )?;
        if let Some(workspace) = replayed {
            return find(&tx, Scope::All, workspace);
        }

        // The workspace and its receipt join the storage's project, which a
        // cluster admin who selected every project does not name.
        let storage: Instance = named::find_named(&tx, self.scope, &input.storage)?;
        check_catalogue(&tx, self.home, storage.project, input.name.as_str())?;
        let volume = storage_volume(&tx, &storage)?;
        check_quota(&tx, &volume, &input.quota)?;
        let uid = allocate_uid(&tx, &volume, &storage)?;
        let value = Workspace {
            id: WorkspaceId::new(),
            project: storage.project,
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
            Scope::Project(storage.project),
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

fn check_catalogue(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    name: &str,
) -> Result<()> {
    quota::admit_record(connection, home, project, Limit::Workspaces)?;
    if records::exists(
        connection,
        "SELECT EXISTS(SELECT 1 FROM workspaces WHERE name = ?1 AND project = ?2)",
        params![name, project],
    )? {
        return Err(StoreError::conflict("workspace name is already in use"));
    }
    Ok(())
}

fn storage_volume(connection: &Connection, storage: &Instance) -> Result<Volume> {
    if storage.desired == DesiredState::Absent || storage.spec.auto_remove {
        return Err(StoreError::conflict(
            "storage instance must retain its files and cannot be automatically removed",
        ));
    }

    let mount = storage
        .spec
        .mounts
        .iter()
        .find(|mount| mount.target == workspace::STORAGE_TARGET && !mount.read_only)
        .ok_or_else(|| {
            StoreError::conflict(
                "storage instance requires a writable quota volume mounted at /storage",
            )
        })?;
    let volume = find_volume(connection, Scope::All, mount.volume)?;
    if volume.spec.filesystem != Filesystem::Ext4Quota
        || volume.state != volume::State::Ready
        || volume.worker != storage.worker
    {
        return Err(StoreError::conflict(
            "storage requires a ready quota volume on its owning worker",
        ));
    }
    Ok(volume)
}

fn check_quota(connection: &Connection, volume: &Volume, quota: &Quota) -> Result<()> {
    let (reserved, inodes): (i64, i64) = connection.query_row(
        VOLUME_RESERVATIONS,
        params![volume.id, workspace::METADATA_BYTES as i64],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    // Leave room for the journal, per-workspace server roots, ext4 metadata,
    // and root-reserved blocks. Reserving quotas never overcommits data.
    let reserved = u64::try_from(reserved)
        .map_err(|_| StoreError::corrupt("stored workspace reservations are corrupt"))?;
    let inodes = u64::try_from(inodes)
        .map_err(|_| StoreError::corrupt("stored workspace reservations are corrupt"))?;
    let capacity = mib(volume.spec.size_mib) * 7 / 10;
    let inode_capacity = mib(volume.spec.size_mib) / 16384 * 7 / 10;
    if reserved.saturating_add(quota.bytes + workspace::METADATA_BYTES) > capacity
        || inodes.saturating_add(quota.inodes + WORKSPACE_INODE_OVERHEAD) > inode_capacity
    {
        return Err(StoreError::quota_exceeded(
            "workspace storage quota capacity is exhausted",
        ));
    }
    Ok(())
}

fn allocate_uid(connection: &Connection, volume: &Volume, storage: &Instance) -> Result<u32> {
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
            return Err(StoreError::conflict(
                "backing volume belongs to another workspace storage instance",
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
        return Err(StoreError::quota_exceeded(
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
