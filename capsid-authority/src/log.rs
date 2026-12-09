use std::path::{Path, PathBuf};

use capsid_database::{AuthorityEpoch, Result, StoreError};
use capsid_host::{FileKind, file_kind};
use capsid_raft::{LogStore, MemberId, caught_up};
use rusqlite::Connection as Sqlite;

use crate::database::Database;

pub(crate) const EPOCH_LABEL: &str = "controller_epoch";

pub(crate) const MEMBER_LABEL: &str = "controller_member";

pub(crate) const JOINING_LABEL: &str = "controller_joining";

pub fn log_path(path: &Path) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(".raft");
    PathBuf::from(name)
}

pub(crate) fn lock_path(log: &Path) -> PathBuf {
    let mut name = log.as_os_str().to_os_string();
    name.push(".lock");
    PathBuf::from(name)
}

pub(crate) fn regular(path: &Path) -> Result<bool> {
    match file_kind(path)? {
        FileKind::Missing => Ok(false),
        FileKind::Regular => Ok(true),
        FileKind::Other => Err(StoreError::authority(
            "controller log must be a regular file",
        )),
    }
}

pub(crate) fn label(path: &Path) -> Result<AuthorityEpoch> {
    LogStore::open(path)?
        .label(EPOCH_LABEL)?
        .ok_or_else(|| StoreError::authority("controller log has no history identity"))?
        .parse()
}

pub fn check_bound_epoch(controller: &Path, expected: &AuthorityEpoch) -> Result<()> {
    let path = log_path(controller);
    if !regular(&path)? {
        return Err(StoreError::authority(
            "bound controller log is missing; restore its accepted history before starting this node",
        ));
    }

    if label(&path)? != *expected {
        return Err(StoreError::authority(
            "bound controller history differs from worker journal",
        ));
    }
    Ok(())
}

pub fn check_recovery_projection(source: &Sqlite, controller: &Path) -> Result<()> {
    let path = log_path(controller);
    if !regular(&path)? {
        return Err(StoreError::authority(
            "controller log is missing; restore its accepted history before offline recovery inspection",
        ));
    }

    // A single controller's logged entries are all committed when it starts.
    if !caught_up(&path, Database::Controller.as_str(), source)? {
        return Err(StoreError::authority(
            "controller database has not applied the accepted history; start the controller before offline recovery inspection",
        ));
    }
    Ok(())
}

pub fn prepare_join(controller: &Path, member: MemberId, epoch: &AuthorityEpoch) -> Result<()> {
    let log = log_path(controller);
    if regular(&log)? || regular(controller)? {
        return Err(StoreError::authority(
            "joining requires a controller with no retained state",
        ));
    }

    let store = LogStore::open(&log)?;
    store.put_label(EPOCH_LABEL, &epoch.to_string())?;
    store.put_label(MEMBER_LABEL, &member.to_string())?;
    store.put_label(JOINING_LABEL, "true")?;
    Ok(())
}
