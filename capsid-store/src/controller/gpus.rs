use std::collections::BTreeMap;

use capsid_database::{Result, records};
use capsid_model::NodeId;
use rusqlite::params;

use crate::controller::ControllerStore;

// A GPU that is back keeps its row, so that the change names its worker.
const PUT: &str = "
    INSERT INTO gpu_withdrawals (uuid, node, reason) VALUES (?1, ?2, ?3)
    ON CONFLICT(uuid) DO UPDATE SET node = excluded.node, reason = excluded.reason";

const WITHDRAWN: &str = "
    SELECT uuid, reason FROM gpu_withdrawals
    WHERE node = ?1 AND reason IS NOT NULL ORDER BY uuid";

impl ControllerStore {
    // Takes a GPU out of service for a reason, or puts it back without one. What
    // runs on it goes on.
    pub fn withdraw_gpu(&mut self, node: NodeId, uuid: &str, reason: Option<&str>) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, PUT, params![uuid, node, reason])?;
        tx.commit()?;
        Ok(())
    }

    pub fn withdrawn_gpus(&self, node: NodeId) -> Result<BTreeMap<String, String>> {
        Ok(records::rows(&self.connection, WITHDRAWN, [node], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?
        .into_iter()
        .collect())
    }
}
