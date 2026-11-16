use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{File, OpenOptions},
    io,
    os::unix::fs::OpenOptionsExt as _,
    path::Path,
};

use cell_guest::{Error, Result, canonical_id, files::write_atomic, read_bounded};
use cell_protocol::workspace::{
    Access, GrantSpec, GrantStatus, MAX_GRANTS, MAX_NEW_GRANTS, MAX_SESSIONS, MAX_WORKSPACES,
    Quota, StorageGrantState, StorageState, is_storage_uid,
};
use serde::{Deserialize, Serialize};

const VERSION: u32 = 1;
const MAX_BYTES: u64 = 16 * 1024 * 1024;
const METADATA_BYTES: u64 = 4 * 1024 * 1024;

const JOURNAL_FILE: &str = "journal.json";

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
    pub(crate) boot: String,
    pub(crate) workspaces: BTreeMap<String, Workspace>,
    pub(crate) grants: BTreeMap<String, GrantStatus>,
    pub(crate) sessions: BTreeMap<String, Session>,
}

fn authority(spec: &GrantSpec) -> Result<()> {
    for value in [
        &spec.id,
        &spec.workspace,
        &spec.attachment,
        &spec.instance,
        &spec.attempt,
        &spec.storage_attempt,
    ] {
        canonical_id(value)?;
    }

    if spec.generation == 0 {
        return Err(Error::Rejected("grant generation must be positive"));
    }
    Ok(())
}

impl Journal {
    pub(crate) fn empty(boot: String) -> Self {
        Self {
            version: VERSION,
            boot,
            workspaces: BTreeMap::new(),
            grants: BTreeMap::new(),
            sessions: BTreeMap::new(),
        }
    }

    pub(crate) fn load(directory: &Path, boot: &str) -> Result<Self> {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(directory.join(JOURNAL_FILE))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::empty(boot.to_owned()));
            }
            Err(error) => return Err(error.into()),
        };
        if !file.metadata()?.is_file() || file.metadata()?.len() > MAX_BYTES {
            return Err(Error::Rejected("storage journal exceeds retention limit"));
        }

        let journal: Self = serde_json::from_slice(&read_bounded(file, MAX_BYTES)?)?;
        journal.validate()?;
        Ok(journal)
    }

    fn validate(&self) -> Result<()> {
        canonical_id(&self.boot)?;
        if self.version != VERSION
            || self.workspaces.len() > MAX_WORKSPACES
            || self.grants.len() > MAX_GRANTS
            || self.sessions.len() > MAX_SESSIONS
        {
            return Err(Error::Rejected("invalid storage journal version or bounds"));
        }

        let mut uids = BTreeSet::new();
        for (id, workspace) in &self.workspaces {
            canonical_id(id)?;
            workspace.quota.validate()?;
            if !is_storage_uid(workspace.uid) || !uids.insert(workspace.uid) {
                return Err(Error::Rejected("invalid or reused storage UID"));
            }
        }

        let mut writers = BTreeSet::new();
        for (id, grant) in &self.grants {
            authority(&grant.spec)?;
            if id != &grant.spec.id {
                return Err(Error::Rejected("grant journal key mismatch"));
            }
            if grant.state != StorageGrantState::Revoked {
                if !self
                    .workspaces
                    .get(&grant.spec.workspace)
                    .is_some_and(|workspace| workspace.state == StorageState::Ready)
                {
                    return Err(Error::Rejected("live grant lacks ready workspace"));
                }
                if grant.spec.access == Access::ReadWrite && !writers.insert(&grant.spec.workspace)
                {
                    return Err(Error::Rejected("conflicting persisted writers"));
                }
            }
        }

        for (id, session) in &self.sessions {
            if !self
                .grants
                .get(id)
                .is_some_and(|grant| grant.state != StorageGrantState::Revoked)
                || session.pid <= 1
                || session.pid > i32::MAX as u32
                || session.start_ticks == 0
            {
                return Err(Error::Rejected("invalid persisted session ownership"));
            }
        }
        Ok(())
    }

    pub(crate) fn save(&self, directory: &Path) -> Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(Error::Rejected("storage journal exceeds retention limit"));
        }

        write_atomic(File::open(directory)?, JOURNAL_FILE, &bytes, 0o600)
    }

    fn allocation_exists(&self, id: &str, uid: u32, quota: Quota) -> Result<bool> {
        canonical_id(id)?;
        quota.validate()?;
        if let Some(existing) = self.workspaces.get(id) {
            return if existing.uid == uid && existing.quota == quota {
                Ok(true)
            } else {
                Err(Error::Rejected(
                    "workspace identity reused with different allocation",
                ))
            };
        }

        if !is_storage_uid(uid) || self.workspaces.values().any(|item| item.uid == uid) {
            return Err(Error::Rejected(
                "storage UID is invalid or already retained",
            ));
        }

        if self.workspaces.len() >= MAX_WORKSPACES {
            return Err(Error::Rejected("workspace identity history is full"));
        }
        Ok(false)
    }

    pub(crate) fn create(&mut self, id: &str, uid: u32, quota: Quota, capacity: u64) -> Result<()> {
        if self.allocation_exists(id, uid, quota)? {
            return Ok(());
        }

        let mut bytes = quota.bytes + METADATA_BYTES;
        let mut inodes = quota.inodes + 16;
        for item in self
            .workspaces
            .values()
            .filter(|item| item.state != StorageState::Removed)
        {
            bytes = bytes
                .checked_add(item.quota.bytes + METADATA_BYTES)
                .ok_or(Error::Rejected("workspace byte reservation overflow"))?;
            inodes = inodes
                .checked_add(item.quota.inodes + 16)
                .ok_or(Error::Rejected("workspace inode reservation overflow"))?;
        }

        if bytes > capacity / 10 * 7 || inodes > capacity / 16384 / 10 * 7 {
            return Err(Error::Rejected(
                "workspace reservations exceed storage capacity",
            ));
        }

        self.workspaces.insert(
            id.to_owned(),
            Workspace {
                uid,
                quota,
                state: StorageState::Creating,
            },
        );
        Ok(())
    }

    pub(crate) fn grant(&mut self, spec: GrantSpec, storage_attempt: &str) -> Result<()> {
        authority(&spec)?;
        if let Some(existing) = self.grants.get(&spec.id) {
            return if existing.spec == spec {
                Ok(())
            } else {
                Err(Error::Rejected(
                    "grant identity reused with different authority",
                ))
            };
        }

        if spec.storage_attempt != storage_attempt {
            return Err(Error::Rejected(
                "grant belongs to another storage execution",
            ));
        }

        if !self
            .workspaces
            .get(&spec.workspace)
            .is_some_and(|item| item.state == StorageState::Ready)
        {
            return Err(Error::Rejected("workspace is not ready"));
        }

        if self.grants.len() >= MAX_NEW_GRANTS {
            return Err(Error::Rejected(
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
                    return Err(Error::Rejected(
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
                return Err(Error::Rejected(
                    "attachment authority changed or generation is stale",
                ));
            }
        }

        if active >= MAX_SESSIONS {
            return Err(Error::Rejected("active grant capacity exhausted"));
        }

        self.grants.insert(
            spec.id.clone(),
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
                return Err(Error::Rejected(
                    "revocation identity conflicts with original grant",
                ));
            }
            if existing.state == StorageGrantState::Active {
                existing.state = StorageGrantState::Revoking;
            }
        } else {
            if self.grants.len() >= MAX_GRANTS {
                return Err(Error::Rejected("unknown revocation history is full"));
            }

            // A delayed grant delivery must not resurrect authority after its revoke.
            self.grants.insert(
                spec.id.clone(),
                GrantStatus {
                    spec,
                    state: StorageGrantState::Revoked,
                },
            );
        }
        Ok(())
    }

    pub(crate) fn delete(&mut self, id: &str, uid: u32, quota: Quota) -> Result<()> {
        let existing = self.allocation_exists(id, uid, quota)?;
        if self
            .grants
            .values()
            .any(|item| item.spec.workspace == id && item.state != StorageGrantState::Revoked)
        {
            return Err(Error::Rejected("workspace still has protected grants"));
        }

        if !existing {
            // Deletion may reach storage before the original create delivery.
            // Retain its immutable allocation before removing any partial files.
            self.workspaces.insert(
                id.to_owned(),
                Workspace {
                    uid,
                    quota,
                    state: StorageState::Deleting,
                },
            );
        }

        let item = self
            .workspaces
            .get_mut(id)
            .ok_or(Error::Rejected("unknown workspace"))?;
        if item.state != StorageState::Removed {
            item.state = StorageState::Deleting;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
