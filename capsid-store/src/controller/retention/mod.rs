use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Attempt, AttemptId, Instance, InstanceId, Operation,
    execution::{COLLECTION_BATCH, HISTORY_CAPACITY},
};
use rusqlite::params;

use crate::controller::{
    ControllerStore,
    instances::{self, update_instance},
    workspaces,
};

const REMOTE_CANDIDATES: &str = "
    SELECT h.id FROM attempt_history h
    WHERE h.instance = ?1
        AND h.id <> ?2
        AND h.id IS NOT ?3
        AND NOT EXISTS(
            SELECT 1 FROM workspace_attachments w
            WHERE (
                json_extract(w.record, '$.execution.attempt') = h.id
                    AND json_extract(w.record, '$.execution.mount.kind') != 'detached'
            )
                OR json_extract(w.record, '$.execution.grant.storage_attempt') = h.id
        )
        AND (
            SELECT COUNT(*) FROM attempt_history newer
            WHERE newer.instance = h.instance AND newer.rowid > h.rowid
        ) >= ?4
    ORDER BY h.rowid
    LIMIT ?5";

const HISTORY_CANDIDATES: &str = "
    SELECT h.record FROM attempt_history h
    JOIN instances i ON i.id = h.instance
    WHERE json_extract(i.record, '$.desired') != 'absent'
        AND h.id != i.attempt
        AND h.id IS NOT json_extract(i.record, '$.previous_attempt')
        AND NOT EXISTS(
            SELECT 1 FROM workspace_attachments w
            WHERE (
                json_extract(w.record, '$.execution.attempt') = h.id
                    AND json_extract(w.record, '$.execution.mount.kind') != 'detached'
            )
                OR json_extract(w.record, '$.execution.grant.storage_attempt') = h.id
        )
        AND (
            SELECT COUNT(*) FROM attempt_history newer
            WHERE newer.instance = h.instance AND newer.rowid > h.rowid
        ) >= ?1
    ORDER BY h.instance <= ?3, h.instance, h.rowid
    LIMIT ?2";

const RETAINS_ATTEMPT: &str = "
    SELECT EXISTS(SELECT 1 FROM attempt_history WHERE id = ?1)
        OR EXISTS(SELECT 1 FROM instances WHERE attempt = ?1)";

const PRUNABLE_OPERATIONS: &str = "
    SELECT record FROM operations
    WHERE instance = ?1
        AND json_extract(record, '$.attempt') = ?2
        AND json_extract(record, '$.source') IN ('restart', 'job')";

const COUNT_ATTEMPT_HISTORY_BY_INSTANCE: &str =
    "SELECT COUNT(*) FROM attempt_history WHERE instance = ?1";

const DELETE_ATTEMPT_HISTORY: &str = "DELETE FROM attempt_history WHERE id = ?1 AND instance = ?2";

const DELETE_OPERATION: &str = "DELETE FROM operations WHERE id = ?1";

pub(crate) fn history_count(connection: &rusqlite::Connection, id: InstanceId) -> Result<u64> {
    records::count(connection, COUNT_ATTEMPT_HISTORY_BY_INSTANCE, [id])
}

pub(crate) fn remote_candidates(
    connection: &rusqlite::Connection,
    instance: &Instance,
) -> Result<Vec<AttemptId>> {
    records::values(
        connection,
        REMOTE_CANDIDATES,
        params![
            instance.id,
            instance.attempt,
            instance.previous_attempt,
            HISTORY_CAPACITY - 1,
            COLLECTION_BATCH
        ],
    )
}

impl ControllerStore {
    #[cfg(any(test, feature = "testing"))]
    pub fn history_count(&self, id: InstanceId) -> Result<u64> {
        history_count(&self.connection, id)
    }

    pub fn history_has_capacity(&self, id: InstanceId) -> Result<bool> {
        Ok(history_count(&self.connection, id)? < HISTORY_CAPACITY)
    }

    pub fn list_history_candidates(&self, after: Option<InstanceId>) -> Result<Vec<Attempt>> {
        records::list(
            &self.connection,
            HISTORY_CANDIDATES,
            params![HISTORY_CAPACITY - 1, COLLECTION_BATCH, after],
        )
    }

    pub fn retains_attempt(&self, id: AttemptId) -> Result<bool> {
        let tx = self.connection.snapshot()?;
        Ok(
            workspaces::references_attempt(&tx, id)?
                || records::exists(&tx, RETAINS_ATTEMPT, [id])?,
        )
    }

    pub fn prune_attempt(&mut self, attempt: &Attempt) -> Result<()> {
        let tx = self.connection.write()?;
        let mut instance = instances::find(&tx, attempt.instance)?;
        if instance.attempt == attempt.id || instance.previous_attempt == Some(attempt.id) {
            return Err(StoreError::conflict(
                "attempt is still a current predecessor",
            ));
        }

        if workspaces::references_attempt(&tx, attempt.id)? {
            return Err(StoreError::busy(
                "workspace endpoint cleanup still requires this attempt",
            ));
        }

        let removed = records::execute(
            &tx,
            DELETE_ATTEMPT_HISTORY,
            params![attempt.id, attempt.instance],
        )?;
        if removed != 0 {
            let operations: Vec<Operation> = records::list(
                &tx,
                PRUNABLE_OPERATIONS,
                params![attempt.instance, attempt.id],
            )?;
            for operation in operations {
                // An operator's operation is the receipt of its request ID, so
                // it stays until the reaper ends the receipt window.
                if operation.request.is_internal() {
                    records::execute(&tx, DELETE_OPERATION, [operation.id])?;
                }
            }

            instance.pruned_attempts = instance.pruned_attempts.saturating_add(1);
            update_instance(&tx, &instance)?;
        }

        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
