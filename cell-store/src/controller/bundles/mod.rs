use cell_model::bundle::Bundle;
use cell_protocol::ContentDigest;
use rusqlite::params;

use super::{ControllerStore, StoreError};
use crate::{
    Resource,
    records::{encode, list},
};

impl ControllerStore {
    // A recorded bundle stays on every controller until it is removed, so a
    // bundle pushed just before a failover still reaches the next leader.
    pub fn record_bundle(&mut self, bundle: &Bundle) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        tx.execute(
            "INSERT INTO bundles (id, record) VALUES (?1, ?2) ON CONFLICT(id) DO NOTHING",
            params![bundle.id.to_string(), encode(bundle)?],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn remove_bundle(&mut self, id: &ContentDigest) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let removed = tx.execute("DELETE FROM bundles WHERE id = ?1", [id.to_string()])?;
        tx.commit()?;
        if removed == 0 {
            return Err(StoreError::not_found(Resource::Bundle, id.to_string()));
        }
        Ok(())
    }

    pub fn list_bundles(&self) -> Result<Vec<Bundle>, StoreError> {
        list(
            &self.connection,
            "SELECT record FROM bundles ORDER BY id",
            [],
        )
    }
}

#[cfg(test)]
mod tests;
