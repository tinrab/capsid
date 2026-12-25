use std::path::{Path, PathBuf};

use capsid_database::{Result, StoreError};
use capsid_host::{FileKind, file_kind};
use capsid_model::AuthorityEpoch;
use capsid_raft::{LogStore, MemberId, caught_up};
use rusqlite::Connection as Sqlite;
use serde::{Deserialize, Serialize};

use crate::database::Database;

pub(crate) const EPOCH_LABEL: &str = "controller_epoch";

pub(crate) const MEMBER_LABEL: &str = "controller_member";

// The era of this controller's group, which each restore and rebuild raises.
pub(crate) const ERA_LABEL: &str = "controller_era";

pub(crate) const JOINING_LABEL: &str = "controller_joining";

pub(crate) fn beside(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_os_string();
    name.push(suffix);
    PathBuf::from(name)
}

pub fn log_path(path: &Path) -> PathBuf {
    beside(path, ".raft")
}

pub(crate) fn lock_path(log: &Path) -> PathBuf {
    beside(log, ".lock")
}

// The file of a controller whose group was replaced by one of the era in it.
pub fn replaced_path(path: &Path) -> PathBuf {
    beside(path, ".replaced")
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
        .map_err(|error| {
            StoreError::corrupt("invalid controller authority epoch").with_source(error)
        })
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

pub(crate) fn number(store: &LogStore, label: &str) -> Result<Option<u64>> {
    store
        .label(label)?
        .map(|value| value.parse())
        .transpose()
        .map_err(|error| StoreError::authority(format!("invalid {label} label")).with_source(error))
}

// What a controller that joins begins with, from the leader's answer.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Joining {
    pub member: MemberId,

    pub epoch: AuthorityEpoch,

    pub era: u64,
}

pub fn prepare_join(controller: &Path, joining: Joining) -> Result<()> {
    let log = log_path(controller);
    if regular(&log)? || regular(controller)? {
        return Err(StoreError::authority(
            "joining requires a controller with no retained state",
        ));
    }

    let store = LogStore::open(&log)?;
    store.put_label(EPOCH_LABEL, &joining.epoch.to_string())?;
    store.put_label(MEMBER_LABEL, &joining.member.to_string())?;
    store.put_label(ERA_LABEL, &joining.era.to_string())?;
    store.put_label(JOINING_LABEL, "true")?;
    Ok(())
}
