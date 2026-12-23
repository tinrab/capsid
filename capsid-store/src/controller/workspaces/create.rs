use capsid_core::units::{KIB, mib};
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, Valid, WorkspaceId,
    project::Limit,
    time::UnixMillis,
    volume::{self, Filesystem, Volume},
    workspace::{self, CreateRequest, Quota, State, Workspace},
};
use capsid_protocol::workspace::{MIN_STORAGE_UID, is_storage_uid};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        projects::quota,
        volumes,
        workspaces::{Receipt, insert_receipt, insert_workspace},
    },
    named,
    receipts::{self, RequestKind},
    scope::Scope,
};

const INSERT_UIDS: &str = "
    INSERT OR IGNORE INTO workspace_storage_uids (volume, storage, next_uid)
    VALUES (?1, ?2, ?3)";

const UIDS_BY_VOLUME: &str =
    "SELECT storage, next_uid FROM workspace_storage_uids WHERE volume = ?1";

const UPDATE_UIDS: &str =
    "UPDATE workspace_storage_uids SET storage = ?2, next_uid = ?3 WHERE volume = ?1";

const SUM_RESERVATIONS: &str = "
    SELECT
        COALESCE(SUM(json_extract(record, '$.quota.bytes') + ?2), 0),
        COALESCE(SUM(json_extract(record, '$.quota.inodes') + ?3), 0)
    FROM workspaces
    WHERE volume = ?1 AND state <> 'removed'";

const VOLUME_HAS_WORKSPACES: &str =
    "SELECT EXISTS(SELECT 1 FROM workspaces WHERE volume = ?1 AND state <> 'removed')";

const INODE_OVERHEAD: u64 = 16;

// One inode for so many bytes, the default of mke2fs.
const BYTES_PER_INODE: u64 = 16 * KIB;

impl ControllerStore {
    pub fn create_workspace(
        &mut self,
        input: Valid<CreateRequest>,
        now: UnixMillis,
    ) -> Result<Workspace> {
        let input = input.into_inner();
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
            return named::find_id(&tx, &workspace);
        }

        // The workspace and its receipt join the storage's project, which a
        // cluster admin who selected every project does not name.
        let storage: Instance = named::find_named(&tx, self.scope, &input.storage)?;
        named::ensure_free::<Workspace>(&tx, storage.project, input.name.as_str())?;
        quota::admit_record(&tx, self.home, storage.project, Limit::Workspaces)?;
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
            now,
        )?;
        insert_workspace(&tx, &value, now)?;
        tx.commit()?;
        Ok(value)
    }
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
    let volume = volumes::find(connection, mount.volume)?;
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
    let (reserved, inodes): (u64, u64) = records::one_row(
        connection,
        SUM_RESERVATIONS,
        params![volume.id, workspace::METADATA_BYTES, INODE_OVERHEAD],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    // Leave room for the journal, per-workspace server roots, ext4 metadata,
    // and root-reserved blocks. Reserving quotas never overcommits data.
    let capacity = mib(volume.spec.size_mib) * 7 / 10;
    let inode_capacity = mib(volume.spec.size_mib) / BYTES_PER_INODE * 7 / 10;
    if reserved.saturating_add(quota.bytes + workspace::METADATA_BYTES) > capacity
        || inodes.saturating_add(quota.inodes + INODE_OVERHEAD) > inode_capacity
    {
        return Err(StoreError::quota_exceeded(
            "workspace storage quota capacity is exhausted",
        ));
    }
    Ok(())
}

fn allocate_uid(connection: &Connection, volume: &Volume, storage: &Instance) -> Result<u32> {
    records::execute(
        connection,
        INSERT_UIDS,
        params![volume.id, storage.id, MIN_STORAGE_UID],
    )?;
    let (owner, uid): (InstanceId, u32) =
        records::one_row(connection, UIDS_BY_VOLUME, [volume.id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    if owner != storage.id && records::exists(connection, VOLUME_HAS_WORKSPACES, [volume.id])? {
        return Err(StoreError::conflict(
            "backing volume belongs to another workspace storage instance",
        ));
    }

    if !is_storage_uid(uid) {
        return Err(StoreError::quota_exceeded(
            "workspace storage identities are exhausted",
        ));
    }

    records::update(
        connection,
        UPDATE_UIDS,
        params![volume.id, storage.id, uid + 1],
        Resource::Volume,
        volume.id,
    )?;
    Ok(uid)
}
