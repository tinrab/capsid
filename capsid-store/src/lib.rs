mod authority;
mod commits;
pub mod controller;
mod images;
mod prunes;
mod pulls;
mod receipts;
mod recovery;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub mod worker;

use std::{borrow::Cow, error::Error as StdError, fmt, io, path::Path, str::FromStr};

pub use authority::{
    Authority, ControllerRole, ControllerStatus, FIRST_MEMBER, Leadership, ReplicatedConnection,
    check_recovery_projection, prepare_join, registry_path,
};
use capsid_host::{FileKind, StateLayout, file_kind};
use capsid_model::{Category, api::NOT_LEADER, versions};
pub use commits::{Commits, MAX_READ_WAIT};
pub use controller::{
    Backend, Backends, ChildDefinition, ControllerStore, GrantReport, ManagementLease, NewInstance,
    Placement, PoolAccess, has_local_instances, recovery_ownership, referenced_images,
};
pub use images::{CatalogName, ImageCatalog, ImageTransaction};
pub use prunes::PruneJournal;
pub use pulls::PullJournal;
pub use recovery::OfflineDatabase;
use rusqlite::Connection;

use capsid_database::StoreError;
use capsid_database::schema::Database;
pub use worker::{WorkerJournal, check_enrollment_state, check_worker_cluster, cluster_worker};

pub fn check_controller_binding(root: &Path) -> Result<(), StoreError> {
    let path = root.worker_db();
    match file_kind(&path)? {
        FileKind::Missing => return Ok(()),
        FileKind::Regular => {}
        FileKind::Other => {
            return Err(StoreError::authority(
                "worker journal is not a regular file",
            ));
        }
    }

    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    let version: u32 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version == 0 {
        // A journal that was never initialized holds no ownership or binding.
        return Ok(());
    }

    if version != versions::STORE_SCHEMA {
        return Err(StoreError::conflict(format!(
            "unsupported worker database schema {version}"
        )));
    }

    if let Some(epoch) = worker::validate(&connection)? {
        authority::check_bound_epoch(&root.controller_db(), &epoch)?;
    }
    Ok(())
}
