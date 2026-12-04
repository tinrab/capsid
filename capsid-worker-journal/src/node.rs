use std::path::Path;

use capsid_host::{FileKind, StateLayout, file_kind};
use capsid_model::{ClusterId, NodeId, cluster::Role};
use rusqlite::{Connection, OpenFlags, OptionalExtension};

use crate::{StoreError, Transactions, WorkerJournal, records};

pub fn read_identity(connection: &Connection) -> Result<NodeId, StoreError> {
    connection
        .query_row("SELECT node FROM node_identity WHERE id = 1", [], |row| {
            row.get::<_, String>(0)
        })
        .optional()?
        .ok_or_else(|| {
            StoreError::conflict("worker node identity is missing; restore its worker journal")
        })?
        .parse()
        .map_err(|_| StoreError::corrupt("worker node identity"))
}

pub fn create_identity(connection: &Connection) -> Result<(), StoreError> {
    connection.execute(
        "INSERT INTO node_identity (id, node) VALUES (1, ?1)",
        [NodeId::new()],
    )?;
    Ok(())
}

pub fn read_role(connection: &Connection) -> Result<Role, StoreError> {
    Ok(
        connection.query_row("SELECT role FROM node_role WHERE id = 1", [], |row| {
            row.get(0)
        })?,
    )
}

pub fn read_cluster(connection: &Connection) -> Result<Option<(ClusterId, String)>, StoreError> {
    let record: Option<(Option<String>, Option<String>)> = connection
        .query_row(
            "SELECT cluster, ca FROM node_cluster WHERE id = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    match record {
        Some((None, None)) => Ok(None),
        Some((Some(cluster), Some(ca)))
            if ca.len() == 64 && ca.bytes().all(|v| v.is_ascii_hexdigit()) =>
        {
            Ok(Some((
                cluster
                    .parse()
                    .map_err(|_| StoreError::corrupt("worker cluster identity"))?,
                ca,
            )))
        }
        _ => Err(StoreError::conflict(
            "worker cluster ownership is missing or invalid",
        )),
    }
}

pub fn cluster_worker(root: &Path) -> Result<bool, StoreError> {
    let path = root.worker_db();
    match file_kind(&path)? {
        FileKind::Missing => return Ok(false),
        FileKind::Other => {
            return Err(StoreError::conflict("worker journal is not a regular file"));
        }
        FileKind::Regular => {}
    }

    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    Ok(read_cluster(&connection)?.is_some())
}

impl WorkerJournal {
    pub fn join_cluster(
        &mut self,
        cluster: ClusterId,
        ca: &str,
        role: Role,
    ) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        if super::authority(&tx)?.is_some() {
            return Err(StoreError::conflict(
                "standalone controller ownership cannot be merged into a worker",
            ));
        }

        match read_cluster(&tx)? {
            Some((existing, expected))
                if existing != cluster || expected != ca || read_role(&tx)? != role =>
            {
                return Err(StoreError::conflict(
                    "worker already belongs to a different cluster authority",
                ));
            }
            Some(_) => {}
            None => {
                tx.execute(
                    "UPDATE node_cluster SET cluster = ?1, ca = ?2 WHERE id = 1",
                    rusqlite::params![cluster, ca],
                )?;
                tx.execute("UPDATE node_role SET role = ?1 WHERE id = 1", [role])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn node_id(&self) -> Result<NodeId, StoreError> {
        read_identity(&self.connection)
    }
}

pub fn check_worker_cluster(
    root: &Path,
    node: NodeId,
    cluster: ClusterId,
    ca: &str,
    role: Role,
) -> Result<(), StoreError> {
    let path = root.worker_db();
    if !matches!(file_kind(&path)?, FileKind::Regular) {
        return Err(StoreError::conflict(
            "worker journal must be a regular file",
        ));
    }

    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if read_identity(&connection)? != node
        || read_cluster(&connection)? != Some((cluster, ca.to_owned()))
        || read_role(&connection)? != role
    {
        return Err(StoreError::conflict(
            "worker credentials differ from its journal identity or cluster authority",
        ));
    }
    Ok(())
}

pub fn check_enrollment_state(
    root: &Path,
    cluster: ClusterId,
    ca: &str,
    role: Role,
) -> Result<(), StoreError> {
    let path = root.worker_db();
    match file_kind(&path)? {
        FileKind::Missing => return Ok(()),
        FileKind::Other => {
            return Err(StoreError::conflict(
                "worker journal must be a regular file",
            ));
        }
        FileKind::Regular => {}
    }

    let connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    if let Some((retained, retained_ca)) = read_cluster(&connection)?
        && (retained != cluster || retained_ca != ca || read_role(&connection)? != role)
    {
        return Err(StoreError::conflict(
            "worker journal belongs to a different cluster authority or role",
        ));
    }

    if records::exists(&connection, "SELECT EXISTS(SELECT 1 FROM attempts)", [])? {
        return Err(StoreError::conflict(
            "worker execution journal is not empty",
        ));
    }
    Ok(())
}
