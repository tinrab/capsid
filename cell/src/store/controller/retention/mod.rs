use rusqlite::params;

use super::{ControllerStore, StoreError, records};
use crate::{
    domain::{Attempt, AttemptId, Instance, InstanceId, Operation},
    retention::{COLLECTION_BATCH, HISTORY_CAPACITY},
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
        AND h.id != json_extract(i.record, '$.attempt')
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
        OR EXISTS(SELECT 1 FROM instances WHERE json_extract(record, '$.attempt') = ?1)";

const PRUNABLE_OPERATIONS: &str = "
    SELECT record FROM operations
    WHERE json_extract(record, '$.instance') = ?1
        AND json_extract(record, '$.attempt') = ?2
        AND json_extract(record, '$.source') IN ('restart', 'job')";

pub(crate) fn history_count(
    connection: &rusqlite::Connection,
    id: InstanceId,
) -> Result<usize, StoreError> {
    let count = records::count(
        connection,
        "SELECT COUNT(*) FROM attempt_history WHERE instance = ?1",
        [id],
    )?;
    usize::try_from(count).map_err(|_| StoreError::Corrupt("historical attempt count"))
}

pub(crate) fn remote_candidates(
    connection: &rusqlite::Connection,
    instance: &Instance,
) -> Result<Vec<AttemptId>, StoreError> {
    records::values(
        connection,
        REMOTE_CANDIDATES,
        params![
            instance.id,
            instance.attempt,
            instance.previous_attempt,
            (HISTORY_CAPACITY - 1) as i64,
            COLLECTION_BATCH as i64
        ],
    )
}

impl ControllerStore {
    pub(crate) fn history_has_capacity(&self, id: InstanceId) -> Result<bool, StoreError> {
        Ok(history_count(&self.connection, id)? < HISTORY_CAPACITY)
    }

    pub(crate) fn list_history_candidates(
        &self,
        after: Option<InstanceId>,
    ) -> Result<Vec<Attempt>, StoreError> {
        records::list(
            &self.connection,
            HISTORY_CANDIDATES,
            params![
                (HISTORY_CAPACITY - 1) as i64,
                COLLECTION_BATCH as i64,
                after.map(|id| id.to_string()).unwrap_or_default()
            ],
        )
    }

    pub(crate) fn retains_attempt(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(super::workspaces::references_attempt(&self.connection, id)?
            || records::exists(&self.connection, RETAINS_ATTEMPT, [id])?)
    }

    pub(crate) fn prune_attempt(&mut self, attempt: &Attempt) -> Result<(), StoreError> {
        let tx = self.connection.write()?;
        let mut instance = super::find_instance(&tx, attempt.instance)?;
        if instance.attempt == attempt.id || instance.previous_attempt == Some(attempt.id) {
            return Err(StoreError::Conflict(
                "attempt is still a current predecessor".into(),
            ));
        }

        if super::workspaces::references_attempt(&tx, attempt.id)? {
            return Err(StoreError::Busy(
                "workspace endpoint cleanup still requires this attempt",
            ));
        }

        let removed = tx.execute(
            "DELETE FROM attempt_history WHERE id = ?1 AND instance = ?2",
            params![attempt.id, attempt.instance],
        )?;
        if removed != 0 {
            let operations: Vec<Operation> = records::list(
                &tx,
                PRUNABLE_OPERATIONS,
                params![attempt.instance, attempt.id],
            )?;
            for operation in operations {
                // Operator request IDs cannot be recognized after deletion. Keep
                // their receipts so reusing one never becomes a new action.
                if operation.request.is_internal() {
                    tx.execute("DELETE FROM operations WHERE id = ?1", [operation.id])?;
                }
            }

            instance.pruned_attempts = instance.pruned_attempts.saturating_add(1);
            tx.execute(
                "UPDATE instances SET record = ?1 WHERE id = ?2",
                params![records::encode(&instance)?, instance.id],
            )?;
        }

        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
