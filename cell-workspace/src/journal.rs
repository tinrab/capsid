//! Durable storage authority. Terminal identities are retained to fence delayed requests.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::Path;

use cell_protocol::workspace::{
    Access, GrantSpec, GrantStatus, MAX_GRANTS, MAX_NEW_GRANTS, MAX_SESSIONS, MAX_WORKSPACES,
    Quota, StorageGrantState, StorageState,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const VERSION: u32 = 1;
const MAX_BYTES: u64 = 16 * 1024 * 1024;
const METADATA_BYTES: u64 = 4 * 1024 * 1024;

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

pub(crate) fn identity(value: &str) -> io::Result<()> {
    let parsed = Uuid::parse_str(value).map_err(io::Error::other)?;
    if parsed.is_nil() || parsed.hyphenated().to_string() != value {
        return Err(io::Error::other(
            "identity must be a canonical nonzero UUID",
        ));
    }
    Ok(())
}

fn authority(spec: &GrantSpec) -> io::Result<()> {
    for value in [
        &spec.id,
        &spec.workspace,
        &spec.attachment,
        &spec.instance,
        &spec.attempt,
        &spec.storage_attempt,
    ] {
        identity(value)?;
    }
    if spec.generation == 0 {
        return Err(io::Error::other("grant generation must be positive"));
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

    pub(crate) fn load(directory: &Path, boot: &str) -> io::Result<Self> {
        let file = match OpenOptions::new()
            .read(true)
            .custom_flags(nix::libc::O_NOFOLLOW)
            .open(directory.join("journal.json"))
        {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok(Self::empty(boot.to_owned()));
            }
            Err(error) => return Err(error),
        };
        if !file.metadata()?.is_file() || file.metadata()?.len() > MAX_BYTES {
            return Err(io::Error::other("storage journal exceeds retention limit"));
        }
        let mut bytes = Vec::new();
        file.take(MAX_BYTES + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("storage journal exceeds retention limit"));
        }
        let journal: Self = serde_json::from_slice(&bytes).map_err(io::Error::other)?;
        journal.validate()?;
        Ok(journal)
    }

    fn validate(&self) -> io::Result<()> {
        identity(&self.boot)?;
        if self.version != VERSION
            || self.workspaces.len() > MAX_WORKSPACES
            || self.grants.len() > MAX_GRANTS
            || self.sessions.len() > MAX_SESSIONS
        {
            return Err(io::Error::other(
                "invalid storage journal version or bounds",
            ));
        }
        let mut uids = std::collections::BTreeSet::new();
        for (id, workspace) in &self.workspaces {
            identity(id)?;
            workspace.quota.validate()?;
            if workspace.uid < 1_000_000
                || workspace.uid > i32::MAX as u32
                || !uids.insert(workspace.uid)
            {
                return Err(io::Error::other("invalid or reused storage UID"));
            }
        }
        let mut writers = std::collections::BTreeSet::new();
        for (id, grant) in &self.grants {
            authority(&grant.spec)?;
            if id != &grant.spec.id {
                return Err(io::Error::other("grant journal key mismatch"));
            }
            if grant.state != StorageGrantState::Revoked {
                if !self
                    .workspaces
                    .get(&grant.spec.workspace)
                    .is_some_and(|workspace| workspace.state == StorageState::Ready)
                {
                    return Err(io::Error::other("live grant lacks ready workspace"));
                }
                if grant.spec.access == Access::ReadWrite && !writers.insert(&grant.spec.workspace)
                {
                    return Err(io::Error::other("conflicting persisted writers"));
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
                return Err(io::Error::other("invalid persisted session ownership"));
            }
        }
        Ok(())
    }

    pub(crate) fn save(&self, directory: &Path) -> io::Result<()> {
        self.validate()?;
        let bytes = serde_json::to_vec(self).map_err(io::Error::other)?;
        if bytes.len() as u64 > MAX_BYTES {
            return Err(io::Error::other("storage journal exceeds retention limit"));
        }
        let temporary = directory.join("journal.tmp");
        match fs::remove_file(&temporary) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(&temporary, directory.join("journal.json"))?;
        File::open(directory)?.sync_all()
    }

    fn allocation_exists(&self, id: &str, uid: u32, quota: Quota) -> io::Result<bool> {
        identity(id)?;
        quota.validate()?;
        if let Some(existing) = self.workspaces.get(id) {
            return if existing.uid == uid && existing.quota == quota {
                Ok(true)
            } else {
                Err(io::Error::other(
                    "workspace identity reused with different allocation",
                ))
            };
        }
        if uid < 1_000_000
            || uid > i32::MAX as u32
            || self.workspaces.values().any(|item| item.uid == uid)
        {
            return Err(io::Error::other(
                "storage UID is invalid or already retained",
            ));
        }
        if self.workspaces.len() >= MAX_WORKSPACES {
            return Err(io::Error::other("workspace identity history is full"));
        }
        Ok(false)
    }

    pub(crate) fn create(
        &mut self,
        id: &str,
        uid: u32,
        quota: Quota,
        capacity: u64,
    ) -> io::Result<()> {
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
                .ok_or_else(|| io::Error::other("workspace byte reservation overflow"))?;
            inodes = inodes
                .checked_add(item.quota.inodes + 16)
                .ok_or_else(|| io::Error::other("workspace inode reservation overflow"))?;
        }
        if bytes > capacity / 10 * 7 || inodes > capacity / 16384 / 10 * 7 {
            return Err(io::Error::other(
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

    pub(crate) fn grant(&mut self, spec: GrantSpec, storage_attempt: &str) -> io::Result<()> {
        authority(&spec)?;
        if let Some(existing) = self.grants.get(&spec.id) {
            return if existing.spec == spec {
                Ok(())
            } else {
                Err(io::Error::other(
                    "grant identity reused with different authority",
                ))
            };
        }
        if spec.storage_attempt != storage_attempt {
            return Err(io::Error::other(
                "grant belongs to another storage execution",
            ));
        }
        if !self
            .workspaces
            .get(&spec.workspace)
            .is_some_and(|item| item.state == StorageState::Ready)
        {
            return Err(io::Error::other("workspace is not ready"));
        }
        if self.grants.len() >= MAX_NEW_GRANTS {
            return Err(io::Error::other(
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
                    return Err(io::Error::other(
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
                return Err(io::Error::other(
                    "attachment authority changed or generation is stale",
                ));
            }
        }
        if active >= MAX_SESSIONS {
            return Err(io::Error::other("active grant capacity exhausted"));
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

    pub(crate) fn revoke(&mut self, spec: GrantSpec) -> io::Result<()> {
        authority(&spec)?;
        if let Some(existing) = self.grants.get_mut(&spec.id) {
            if existing.spec != spec {
                return Err(io::Error::other(
                    "revocation identity conflicts with original grant",
                ));
            }
            if existing.state == StorageGrantState::Active {
                existing.state = StorageGrantState::Revoking;
            }
        } else {
            if self.grants.len() >= MAX_GRANTS {
                return Err(io::Error::other("unknown revocation history is full"));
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

    pub(crate) fn delete(&mut self, id: &str, uid: u32, quota: Quota) -> io::Result<()> {
        let existing = self.allocation_exists(id, uid, quota)?;
        if self
            .grants
            .values()
            .any(|item| item.spec.workspace == id && item.state != StorageGrantState::Revoked)
        {
            return Err(io::Error::other("workspace still has protected grants"));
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
            .ok_or_else(|| io::Error::other("unknown workspace"))?;
        if item.state != StorageState::Removed {
            item.state = StorageState::Deleting;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
