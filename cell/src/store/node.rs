//! Worker identity migrates atomically with its execution journal.

use rusqlite::{Connection, OptionalExtension};

use super::{StoreError, WorkerJournal};
use crate::cluster::Role;
use crate::domain::{ClusterId, NodeId};

pub(super) fn read_identity(connection: &Connection) -> Result<NodeId, StoreError> {
    connection
        .query_row("SELECT node FROM node_identity WHERE id=1", [], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .ok_or_else(|| {
            StoreError::Conflict(
                "worker node identity is missing; restore its worker journal".into(),
            )
        })?
        .parse()
        .map_err(|_| StoreError::Conflict("worker node identity is invalid".into()))
}

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE node_identity(id INTEGER PRIMARY KEY CHECK(id=1), node TEXT NOT NULL);
         CREATE TABLE node_cluster(
             id INTEGER PRIMARY KEY CHECK(id=1),cluster TEXT,ca TEXT,
             CHECK((cluster IS NULL AND ca IS NULL) OR (cluster IS NOT NULL AND ca IS NOT NULL)));
         INSERT INTO node_cluster VALUES(1,NULL,NULL);
         CREATE TABLE node_role(id INTEGER PRIMARY KEY CHECK(id=1),role TEXT NOT NULL CHECK(role IN ('worker','proxy')));
         INSERT INTO node_role VALUES(1,'worker');",
    )?;
    connection.execute(
        "INSERT INTO node_identity(id,node) VALUES(1,?1)",
        [NodeId::new().to_string()],
    )?;
    Ok(())
}

pub(super) fn read_role(connection: &Connection) -> Result<Role, StoreError> {
    let role: String =
        connection.query_row("SELECT role FROM node_role WHERE id=1", [], |r| r.get(0))?;
    role.parse()
        .map_err(|_| StoreError::Conflict("node role is invalid".into()))
}

pub(super) fn read_cluster(
    connection: &Connection,
) -> Result<Option<(ClusterId, String)>, StoreError> {
    let record: Option<(Option<String>, Option<String>)> = connection
        .query_row("SELECT cluster,ca FROM node_cluster WHERE id=1", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .optional()?;
    match record {
        Some((None, None)) => Ok(None),
        Some((Some(cluster), Some(ca)))
            if ca.len() == 64 && ca.bytes().all(|v| v.is_ascii_hexdigit()) =>
        {
            Ok(Some((
                cluster.parse().map_err(|_| {
                    StoreError::Conflict("worker cluster identity is invalid".into())
                })?,
                ca,
            )))
        }
        _ => Err(StoreError::Conflict(
            "worker cluster ownership is missing or invalid".into(),
        )),
    }
}

pub(crate) fn cluster_worker(root: &std::path::Path) -> Result<bool, StoreError> {
    let path = root.join("worker.db");
    match std::fs::symlink_metadata(&path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e.into()),
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(StoreError::Conflict(
                "worker journal is not a regular file".into(),
            ));
        }
        Ok(_) => {}
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    Ok(read_cluster(&connection)?.is_some())
}

impl WorkerJournal {
    pub(crate) fn join_cluster(
        &mut self,
        cluster: ClusterId,
        ca: &str,
        role: Role,
    ) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        if super::worker_authority(&tx)?.is_some() {
            return Err(StoreError::Conflict(
                "standalone controller ownership cannot be merged into a worker".into(),
            ));
        }
        match read_cluster(&tx)? {
            Some((existing, expected))
                if existing != cluster || expected != ca || read_role(&tx)? != role =>
            {
                return Err(StoreError::Conflict(
                    "worker already belongs to a different cluster authority".into(),
                ));
            }
            Some(_) => {}
            None => {
                tx.execute(
                    "UPDATE node_cluster SET cluster=?1,ca=?2 WHERE id=1",
                    rusqlite::params![cluster.to_string(), ca],
                )?;
                tx.execute(
                    "UPDATE node_role SET role=?1 WHERE id=1",
                    [match role {
                        Role::Worker => "worker",
                        Role::Proxy => "proxy",
                        Role::Controller => "controller",
                    }],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    /// Stable worker identity, retained independently of controller projections.
    pub fn node_id(&self) -> Result<NodeId, StoreError> {
        read_identity(&self.connection)
    }
}

pub(crate) fn check_worker_cluster(
    root: &std::path::Path,
    node: NodeId,
    cluster: ClusterId,
    ca: &str,
    role: Role,
) -> Result<(), StoreError> {
    let path = root.join("worker.db");
    if !std::fs::symlink_metadata(&path)?.file_type().is_file() {
        return Err(StoreError::Conflict(
            "worker journal must be a regular file".into(),
        ));
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if read_identity(&connection)? != node
        || read_cluster(&connection)? != Some((cluster, ca.to_owned()))
        || read_role(&connection)? != role
    {
        return Err(StoreError::Conflict(
            "worker credentials differ from its journal identity or cluster authority".into(),
        ));
    }
    Ok(())
}

/// Inspect an existing worker journal before enrollment without creating or
/// migrating it. Empty standalone journals may be claimed once; retained
/// cluster authority and execution records may not be rewritten by a retry.
pub(crate) fn check_enrollment_state(
    root: &std::path::Path,
    cluster: ClusterId,
    ca: &str,
    role: Role,
) -> Result<(), StoreError> {
    let path = root.join("worker.db");
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    };
    if !metadata.file_type().is_file() {
        return Err(StoreError::Conflict(
            "worker journal must be a regular file".into(),
        ));
    }
    let connection = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if let Some((retained, retained_ca)) = read_cluster(&connection)?
        && (retained != cluster || retained_ca != ca || read_role(&connection)? != role)
    {
        return Err(StoreError::Conflict(
            "worker journal belongs to a different cluster authority or role".into(),
        ));
    }
    let attempts: bool =
        connection.query_row("SELECT EXISTS(SELECT 1 FROM attempts)", [], |row| {
            row.get(0)
        })?;
    if attempts {
        return Err(StoreError::Conflict(
            "worker execution journal is not empty".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn worker_identity_survives_reopen_and_controller_rebuild() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("worker.db");
        let mut controller =
            super::super::ControllerStore::open(&root.path().join("controller.db"))?;
        let mut journal = WorkerJournal::open(&path)?;
        let id = journal.node_id()?;
        journal.bind_authority(&controller.authority_epoch()?)?;
        drop(journal);
        let expected_epoch = controller.authority_epoch()?;
        drop(controller);
        std::fs::remove_file(root.path().join("controller.db"))?;
        controller = super::super::ControllerStore::open(&root.path().join("controller.db"))?;
        assert_eq!(controller.authority_epoch()?, expected_epoch);
        assert_eq!(WorkerJournal::open(&path)?.node_id()?, id);
        assert_ne!(
            WorkerJournal::open(&root.path().join("other.db"))?.node_id()?,
            id
        );
        Ok(())
    }

    #[test]
    fn modern_missing_or_malformed_identity_is_not_regenerated() -> Result {
        for damage in [
            "DROP TABLE node_identity",
            "DELETE FROM node_identity",
            "UPDATE node_identity SET node='not-a-node-id'",
        ] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("worker.db");
            let journal = WorkerJournal::open(&path)?;
            journal.connection.execute_batch(damage)?;
            drop(journal);
            let before = std::fs::read(&path)?;
            assert!(
                super::super::check_controller_binding(root.path()).is_err(),
                "{damage}"
            );
            assert!(!root.path().join("controller.db").exists());
            assert_eq!(std::fs::read(&path)?, before);
            assert!(WorkerJournal::open(&path).is_err(), "{damage}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod role_tests {
    use super::*;
    type Result = std::result::Result<(), Box<dyn std::error::Error>>;

    #[test]
    fn enrolled_proxy_role_cannot_change_or_start_a_worker_agent() -> Result {
        let root = tempfile::tempdir()?;
        let path = root.path().join("worker.db");
        let cluster = ClusterId::new();
        let ca = "b".repeat(64);
        let mut journal = WorkerJournal::open(&path)?;
        journal.join_cluster(cluster, &ca, Role::Proxy)?;
        let node = journal.node_id()?;
        assert!(journal.begin_agent().is_err());
        assert_eq!(super::super::agent::read(&journal.connection)?, (None, 0));
        assert!(journal.join_cluster(cluster, &ca, Role::Worker).is_err());
        drop(journal);
        let mut journal = WorkerJournal::open(&path)?;
        journal.join_cluster(cluster, &ca, Role::Proxy)?;
        assert!(journal.begin_agent().is_err());
        check_worker_cluster(root.path(), node, cluster, &ca, Role::Proxy)?;
        assert!(check_worker_cluster(root.path(), node, cluster, &ca, Role::Worker).is_err());
        Ok(())
    }

    #[test]
    fn modern_role_damage_is_rejected_before_migration_can_recreate_it() -> Result {
        for damage in ["DELETE FROM node_role", "DROP TABLE node_role"] {
            let root = tempfile::tempdir()?;
            let path = root.path().join("worker.db");
            let journal = WorkerJournal::open(&path)?;
            journal.connection.execute_batch(damage)?;
            drop(journal);
            assert!(WorkerJournal::open(&path).is_err());
            assert!(super::super::check_controller_binding(root.path()).is_err());
        }
        Ok(())
    }
}
