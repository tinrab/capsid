use std::{
    collections::{BTreeMap, BTreeSet},
    fs::OpenOptions,
    io::Write as _,
    os::unix::fs::OpenOptionsExt as _,
    path::Path,
};

use capsid_core::{
    IgnoreNotFound, files, len_u64,
    units::{KIB, MIB},
};
use capsid_guest::{Error, Result};
use capsid_protocol::{
    AttemptId, WORKSPACE_JOURNAL, WorkspaceGrantId, WorkspaceId, read_bounded,
    workspace::{
        Access, GrantSpec, GrantStatus, MAX_GRANTS, MAX_NEW_GRANTS, MAX_SESSIONS, MAX_WORKSPACES,
        Quota, StorageGrantState, StorageState, is_storage_uid,
    },
};
use rustix::fs::OFlags;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const JOURNAL_FILE: &str = "journal.json";

const MAX_BYTES: u64 = 16 * MIB;

const METADATA_BYTES: u64 = 4 * MIB;

const METADATA_INODES: u64 = 16;

pub(crate) const BYTES_PER_INODE: u64 = 16 * KIB;

// Reservations may claim seven tenths of the filesystem, leaving the rest for
// ext4 metadata and the service's own files.
fn reservable(total: u64) -> u64 {
    total / 10 * 7
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Workspace {
    pub(crate) uid: u32,

    pub(crate) quota: Quota,

    pub(crate) state: StorageState,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Session {
    pub(crate) pid: u32,

    pub(crate) start_ticks: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Journal {
    version: u32,

    pub(crate) boot: Uuid,

    pub(crate) workspaces: BTreeMap<WorkspaceId, Workspace>,

    pub(crate) grants: BTreeMap<WorkspaceGrantId, GrantStatus>,

    pub(crate) sessions: BTreeMap<WorkspaceGrantId, Session>,
}

fn authority(spec: &GrantSpec) -> Result<()> {
    if spec.generation == 0 {
        return Err(Error::invalid("grant generation must be positive"));
    }
    Ok(())
}

impl Journal {
    pub(crate) fn empty(boot: Uuid) -> Self {
        Self {
            version: WORKSPACE_JOURNAL,
            boot,
            workspaces: BTreeMap::new(),
            grants: BTreeMap::new(),
            sessions: BTreeMap::new(),
        }
    }

    pub(crate) fn load(directory: &Path, boot: Uuid) -> Result<Self> {
        let Some(file) = OpenOptions::new()
            .read(true)
            .custom_flags(OFlags::NOFOLLOW.bits().cast_signed())
            .open(directory.join(JOURNAL_FILE))
            .ignore_not_found()?
        else {
            return Ok(Self::empty(boot));
        };
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() > MAX_BYTES {
            return Err(Error::corrupt("storage journal exceeds retention limit"));
        }

        let journal: Self =
            serde_json::from_slice(&read_bounded(file, MAX_BYTES)?).map_err(|error| {
                Error::corrupt("the storage journal does not parse").with_source(error)
            })?;
        journal.validate()?;
        Ok(journal)
    }

    fn validate(&self) -> Result<()> {
        if self.boot.is_nil() {
            return Err(Error::corrupt("storage journal names no boot"));
        }

        if self.version != WORKSPACE_JOURNAL
            || self.workspaces.len() > MAX_WORKSPACES
            || self.grants.len() > MAX_GRANTS
            || self.sessions.len() > MAX_SESSIONS
        {
            return Err(Error::corrupt("invalid storage journal version or bounds"));
        }

        let mut uids = BTreeSet::new();
        for workspace in self.workspaces.values() {
            workspace.quota.validate()?;
            if !is_storage_uid(workspace.uid) || !uids.insert(workspace.uid) {
                return Err(Error::corrupt("invalid or reused storage UID"));
            }
        }

        let mut writers = BTreeSet::new();
        for (id, grant) in &self.grants {
            authority(&grant.spec)?;
            if id != &grant.spec.id {
                return Err(Error::corrupt("grant journal key mismatch"));
            }
            if grant.state != StorageGrantState::Revoked {
                if !self
                    .workspaces
                    .get(&grant.spec.workspace)
                    .is_some_and(|workspace| workspace.state == StorageState::Ready)
                {
                    return Err(Error::corrupt("live grant lacks ready workspace"));
                }
                if grant.spec.access == Access::ReadWrite && !writers.insert(&grant.spec.workspace)
                {
                    return Err(Error::corrupt("conflicting persisted writers"));
                }
            }
        }

        for (id, session) in &self.sessions {
            if !self
                .grants
                .get(id)
                .is_some_and(|grant| grant.state != StorageGrantState::Revoked)
                || session.pid <= 1
                || session.pid > i32::MAX.unsigned_abs()
                || session.start_ticks == 0
            {
                return Err(Error::corrupt("invalid persisted session ownership"));
            }
        }
        Ok(())
    }

    pub(crate) fn save(&self, directory: &Path) -> Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)?;
        if len_u64(bytes.len()) > MAX_BYTES {
            return Err(Error::quota_exceeded(
                "storage journal exceeds retention limit",
            ));
        }

        Ok(files::atomic_write(
            &directory.join(JOURNAL_FILE),
            |file| file.write_all(&bytes),
        )?)
    }

    fn allocation_exists(&self, id: WorkspaceId, uid: u32, quota: Quota) -> Result<bool> {
        quota.validate()?;
        if let Some(existing) = self.workspaces.get(&id) {
            return if existing.uid == uid && existing.quota == quota {
                Ok(true)
            } else {
                Err(Error::conflict(
                    "workspace identity reused with different allocation",
                ))
            };
        }

        if !is_storage_uid(uid) || self.workspaces.values().any(|item| item.uid == uid) {
            return Err(Error::conflict(
                "storage UID is invalid or already retained",
            ));
        }

        if self.workspaces.len() >= MAX_WORKSPACES {
            return Err(Error::conflict("workspace identity history is full"));
        }
        Ok(false)
    }

    pub(crate) fn allocate(
        &mut self,
        id: WorkspaceId,
        uid: u32,
        quota: Quota,
        capacity: u64,
    ) -> Result<()> {
        if self.allocation_exists(id, uid, quota)? {
            return Ok(());
        }

        let mut bytes = quota.bytes + METADATA_BYTES;
        let mut inodes = quota.inodes + METADATA_INODES;
        for item in self
            .workspaces
            .values()
            .filter(|item| item.state != StorageState::Removed)
        {
            bytes = bytes
                .checked_add(item.quota.bytes + METADATA_BYTES)
                .ok_or_else(|| Error::conflict("workspace byte reservation overflow"))?;
            inodes = inodes
                .checked_add(item.quota.inodes + METADATA_INODES)
                .ok_or_else(|| Error::conflict("workspace inode reservation overflow"))?;
        }

        if bytes > reservable(capacity) || inodes > reservable(capacity / BYTES_PER_INODE) {
            return Err(Error::conflict(
                "workspace reservations exceed storage capacity",
            ));
        }

        self.workspaces.insert(
            id,
            Workspace {
                uid,
                quota,
                state: StorageState::Creating,
            },
        );
        Ok(())
    }

    pub(crate) fn grant(&mut self, spec: GrantSpec, storage_attempt: AttemptId) -> Result<()> {
        authority(&spec)?;
        if let Some(existing) = self.grants.get(&spec.id) {
            return if existing.spec == spec {
                Ok(())
            } else {
                Err(Error::conflict(
                    "grant identity reused with different authority",
                ))
            };
        }

        if spec.storage_attempt != storage_attempt {
            return Err(Error::conflict(
                "grant belongs to another storage execution",
            ));
        }

        if !self
            .workspaces
            .get(&spec.workspace)
            .is_some_and(|item| item.state == StorageState::Ready)
        {
            return Err(Error::conflict("workspace is not ready"));
        }

        if self.grants.len() >= MAX_NEW_GRANTS {
            return Err(Error::conflict(
                "new grant history is full; revocation remains available",
            ));
        }

        let mut active = 0;
        for existing in self.grants.values() {
            if existing.state != StorageGrantState::Revoked {
                active += 1;
                if (existing.spec.workspace == spec.workspace
                    && existing.spec.access == Access::ReadWrite
                    && spec.access == Access::ReadWrite)
                    || existing.spec.attachment == spec.attachment
                {
                    return Err(Error::conflict(
                        "writer or attachment still reserved by an old grant",
                    ));
                }
            }
            if existing.spec.attachment == spec.attachment
                && (existing.spec.workspace != spec.workspace
                    || existing.spec.instance != spec.instance
                    || existing.spec.access != spec.access
                    || existing.spec.generation >= spec.generation)
            {
                return Err(Error::conflict(
                    "attachment authority changed or generation is stale",
                ));
            }
        }

        if active >= MAX_SESSIONS {
            return Err(Error::conflict("active grant capacity exhausted"));
        }

        self.grants.insert(
            spec.id,
            GrantStatus {
                spec,
                state: StorageGrantState::Active,
            },
        );
        Ok(())
    }

    pub(crate) fn revoke(&mut self, spec: GrantSpec) -> Result<()> {
        authority(&spec)?;
        if let Some(existing) = self.grants.get_mut(&spec.id) {
            if existing.spec != spec {
                return Err(Error::conflict(
                    "revocation identity conflicts with original grant",
                ));
            }
            if existing.state == StorageGrantState::Active {
                existing.state = StorageGrantState::Revoking;
            }
        } else {
            if self.grants.len() >= MAX_GRANTS {
                return Err(Error::conflict("unknown revocation history is full"));
            }

            // A delayed grant delivery must not resurrect authority after its revoke.
            self.grants.insert(
                spec.id,
                GrantStatus {
                    spec,
                    state: StorageGrantState::Revoked,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn delete(&mut self, id: WorkspaceId, uid: u32, quota: Quota) -> Result<()> {
        let existing = self.allocation_exists(id, uid, quota)?;
        if self
            .grants
            .values()
            .any(|item| item.spec.workspace == id && item.state != StorageGrantState::Revoked)
        {
            return Err(Error::conflict("workspace still has protected grants"));
        }

        if !existing {
            // Deletion may reach storage before the original create delivery.
            // Retain its immutable allocation before removing any partial files.
            self.workspaces.insert(
                id,
                Workspace {
                    uid,
                    quota,
                    state: StorageState::Deleting,
                },
            );
        }

        let item = self
            .workspaces
            .get_mut(&id)
            .ok_or_else(|| Error::internal("the workspace to delete disappeared"))?;
        if item.state != StorageState::Removed {
            item.state = StorageState::Deleting;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
