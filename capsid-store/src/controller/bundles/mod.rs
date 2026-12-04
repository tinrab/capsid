use capsid_database::{
    Resource,
    records::{self, encode, list},
};
use capsid_model::{
    ProjectId,
    bundle::{Bundle, Mount},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

use crate::controller::{ControllerStore, StoreError};

const HELD: &str = "SELECT EXISTS(SELECT 1 FROM bundles WHERE project = ?1 AND id = ?2)";

// A spec mounts only bundles its project pushed; bundle content is shared
// between projects, but references are not.
pub(crate) fn check(
    connection: &Connection,
    project: ProjectId,
    mounts: &[Mount],
) -> Result<(), StoreError> {
    for mount in mounts {
        if !records::exists(connection, HELD, params![project, mount.bundle.to_string()])? {
            return Err(StoreError::not_found(
                Resource::Bundle,
                mount.bundle.to_string(),
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    // A recorded bundle stays on every controller until it is removed, so a
    // bundle pushed just before a failover still reaches the next leader.
    pub fn record_bundle(&mut self, bundle: &Bundle) -> Result<(), StoreError> {
        let project = self.project();
        let tx = self.connection.write()?;
        tx.execute(
            "INSERT INTO bundles (project, id, record) VALUES (?1, ?2, ?3)
            ON CONFLICT(project, id) DO NOTHING",
            params![project, bundle.id.to_string(), encode(bundle)?],
        )?;
        tx.commit()?;
        Ok(())
    }

    // Removes the project's reference and reports whether another project
    // still holds the content.
    pub fn remove_bundle(&mut self, id: &ContentDigest) -> Result<bool, StoreError> {
        let project = self.project();
        let tx = self.connection.write()?;
        let removed = tx.execute(
            "DELETE FROM bundles WHERE project = ?1 AND id = ?2",
            params![project, id.to_string()],
        )?;
        if removed == 0 {
            return Err(StoreError::not_found(Resource::Bundle, id.to_string()));
        }

        let held = records::exists(
            &tx,
            "SELECT EXISTS(SELECT 1 FROM bundles WHERE id = ?1)",
            [id.to_string()],
        )?;
        tx.commit()?;
        Ok(held)
    }

    pub fn list_bundles(&self) -> Result<Vec<Bundle>, StoreError> {
        list(
            &self.connection,
            "SELECT record FROM bundles WHERE ?1 IS NULL OR project = ?1
            GROUP BY id ORDER BY id",
            [self.scope],
        )
    }
}

#[cfg(test)]
mod tests;
