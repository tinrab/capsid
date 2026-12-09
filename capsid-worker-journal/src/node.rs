use std::path::Path;

use capsid_database::{Result, StoreError, records, schema, sql::Transactions};
use capsid_host::StateLayout;
use capsid_model::{ClusterId, NodeId, cluster::Role};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, OptionalExtension, params};

use crate::{WorkerJournal, authority};

const IDENTITY: &str = "SELECT node FROM node_identity WHERE id = 1";

const CREATE_IDENTITY: &str = "INSERT INTO node_identity (id, node) VALUES (1, ?1)";

const ROLE: &str = "SELECT role FROM node_role WHERE id = 1";

const CLUSTER: &str = "SELECT cluster, ca FROM node_cluster WHERE id = 1";

const JOIN_CLUSTER: &str = "UPDATE node_cluster SET cluster = ?1, ca = ?2 WHERE id = 1";

const SET_ROLE: &str = "UPDATE node_role SET role = ?1 WHERE id = 1";

const HAS_ATTEMPTS: &str = "SELECT EXISTS(SELECT 1 FROM attempts)";

pub(crate) fn find_identity(connection: &Connection) -> Result<NodeId> {
    records::value(connection, IDENTITY, [])?.ok_or_else(|| {
        StoreError::corrupt("worker node identity is missing; restore its worker journal")
    })
}

pub(crate) fn create_identity(connection: &Connection) -> Result<()> {
    records::execute(connection, CREATE_IDENTITY, [NodeId::new()])?;
    Ok(())
}

pub(crate) fn find_role(connection: &Connection) -> Result<Role> {
    Ok(connection.query_row(ROLE, [], |row| row.get(0))?)
}

pub(crate) fn get_cluster(connection: &Connection) -> Result<Option<(ClusterId, ContentDigest)>> {
    let record: Option<(Option<ClusterId>, Option<ContentDigest>)> = connection
        .query_row(CLUSTER, [], |row| Ok((row.get(0)?, row.get(1)?)))
        .optional()?;
    match record {
        Some((None, None)) => Ok(None),
        Some((Some(cluster), Some(ca))) => Ok(Some((cluster, ca))),
        _ => Err(StoreError::corrupt(
            "worker cluster ownership is missing or invalid",
        )),
    }
}

pub fn cluster_worker(root: &Path) -> Result<bool> {
    let Some(connection) = schema::open_read_only(&root.worker_db())? else {
        return Ok(false);
    };
    Ok(get_cluster(&connection)?.is_some())
}

impl WorkerJournal {
    pub fn join_cluster(
        &mut self,
        cluster: ClusterId,
        ca: &ContentDigest,
        role: Role,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        if authority(&tx)?.is_some() {
            return Err(StoreError::conflict(
                "standalone controller ownership cannot be merged into a worker",
            ));
        }

        match get_cluster(&tx)? {
            Some((existing, expected))
                if existing != cluster || expected != *ca || find_role(&tx)? != role =>
            {
                return Err(StoreError::conflict(
                    "worker already belongs to a different cluster authority",
                ));
            }
            Some(_) => {}
            None => {
                records::execute(&tx, JOIN_CLUSTER, params![cluster, ca])?;
                records::execute(&tx, SET_ROLE, [role])?;
            }
        }

        tx.commit()?;
        Ok(())
    }

    pub fn node_id(&self) -> Result<NodeId> {
        find_identity(&self.connection)
    }
}

pub fn check_worker_cluster(
    root: &Path,
    node: NodeId,
    cluster: ClusterId,
    ca: &ContentDigest,
    role: Role,
) -> Result<()> {
    let connection = schema::open_read_only(&root.worker_db())?
        .ok_or_else(|| StoreError::corrupt("worker journal is missing or uninitialized"))?;
    if find_identity(&connection)? != node
        || get_cluster(&connection)? != Some((cluster, ca.clone()))
        || find_role(&connection)? != role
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
    ca: &ContentDigest,
    role: Role,
) -> Result<()> {
    let Some(connection) = schema::open_read_only(&root.worker_db())? else {
        return Ok(());
    };
    if let Some((retained, retained_ca)) = get_cluster(&connection)?
        && (retained != cluster || retained_ca != *ca || find_role(&connection)? != role)
    {
        return Err(StoreError::conflict(
            "worker journal belongs to a different cluster authority or role",
        ));
    }

    if records::exists(&connection, HAS_ATTEMPTS, [])? {
        return Err(StoreError::conflict(
            "worker execution journal is not empty",
        ));
    }
    Ok(())
}
