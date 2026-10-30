//! Collection commits only after the worker has durably removed old resources.

use rusqlite::{TransactionBehavior, params};

use super::{ControllerStore, StoreError};
use crate::{
    domain::{Attempt, AttemptId, Instance, InstanceId, Operation},
    retention::{COLLECTION_BATCH, HISTORY_CAPACITY},
};

pub(super) fn history_count(
    connection: &rusqlite::Connection,
    id: InstanceId,
) -> Result<usize, StoreError> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM attempt_history WHERE instance=?1",
        [id.to_string()],
        |row| row.get(0),
    )?;
    usize::try_from(count)
        .map_err(|_| StoreError::Conflict("invalid historical attempt count".into()))
}

pub(super) fn remote_candidates(
    connection: &rusqlite::Connection,
    instance: &Instance,
) -> Result<Vec<AttemptId>, StoreError> {
    let mut query=connection.prepare("SELECT h.id FROM attempt_history h WHERE h.instance=?1
        AND h.id<>?2 AND h.id IS NOT ?3
        AND NOT EXISTS(SELECT 1 FROM workspace_attachments w WHERE
            (json_extract(w.record,'$.execution.attempt')=h.id AND json_extract(w.record,'$.execution.mount.kind')!='detached')
            OR json_extract(w.record,'$.execution.grant.storage_attempt')=h.id)
        AND (SELECT count(*) FROM attempt_history newer WHERE newer.instance=h.instance AND newer.rowid>h.rowid)>=?4
        ORDER BY h.rowid LIMIT ?5")?;
    query
        .query_map(
            params![
                instance.id.to_string(),
                instance.attempt.to_string(),
                instance.previous_attempt.map(|id| id.to_string()),
                (HISTORY_CAPACITY - 1) as i64,
                COLLECTION_BATCH as i64
            ],
            |r| r.get::<_, String>(0),
        )?
        .map(|r| {
            r?.parse()
                .map_err(|error: uuid::Error| StoreError::Conflict(error.to_string()))
        })
        .collect()
}

impl ControllerStore {
    /// Refuse unbounded history when collection is blocked by uncertain ownership.
    pub(crate) fn history_has_capacity(&self, id: InstanceId) -> Result<bool, StoreError> {
        Ok(history_count(&self.connection, id)? < HISTORY_CAPACITY)
    }

    /// Oldest excess records. The newest predecessor and current attempt are pinned.
    pub(crate) fn history_candidates(
        &self,
        after: Option<InstanceId>,
    ) -> Result<Vec<Attempt>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT h.record FROM attempt_history h JOIN instances i ON i.id=h.instance
             WHERE json_extract(i.record,'$.desired') != 'absent'
             AND h.id != json_extract(i.record,'$.attempt')
             AND h.id IS NOT json_extract(i.record,'$.previous_attempt')
             AND NOT EXISTS(SELECT 1 FROM workspace_attachments w WHERE
                 (json_extract(w.record,'$.execution.attempt')=h.id AND json_extract(w.record,'$.execution.mount.kind')!='detached')
                 OR json_extract(w.record,'$.execution.grant.storage_attempt')=h.id)
             AND (SELECT COUNT(*) FROM attempt_history newer
                  WHERE newer.instance=h.instance AND newer.rowid>h.rowid) >= ?1
             ORDER BY h.instance<=?3, h.instance, h.rowid LIMIT ?2",
        )?;
        let records = statement.query_map(
            params![
                (HISTORY_CAPACITY - 1) as i64,
                COLLECTION_BATCH as i64,
                after.map(|id| id.to_string()).unwrap_or_default()
            ],
            |row| row.get::<_, String>(0),
        )?;
        records
            .map(|record| Ok(serde_json::from_str(&record?)?))
            .collect()
    }

    /// Whether a worker record remains referenced by a current or retained attempt.
    pub(crate) fn retains_attempt(&self, id: AttemptId) -> Result<bool, StoreError> {
        Ok(super::workspaces::references_attempt(&self.connection, id)?
            || self.connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM attempt_history WHERE id=?1)
             OR EXISTS(SELECT 1 FROM instances WHERE json_extract(record,'$.attempt')=?1)",
                [id.to_string()],
                |row| row.get(0),
            )?)
    }

    /// Forget an old history only after its worker cleanup is durably complete.
    pub(crate) fn prune_attempt(&mut self, attempt: &Attempt) -> Result<(), StoreError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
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
            "DELETE FROM attempt_history WHERE id=?1 AND instance=?2",
            params![attempt.id.to_string(), attempt.instance.to_string()],
        )?;
        if removed != 0 {
            let operations = {
                let mut statement = tx.prepare(
                    "SELECT record FROM operations
                    WHERE json_extract(record,'$.instance')=?1
                    AND json_extract(record,'$.attempt')=?2
                    AND json_extract(record,'$.source') IN ('restart','job')",
                )?;
                statement
                    .query_map(
                        params![attempt.instance.to_string(), attempt.id.to_string()],
                        |row| row.get::<_, String>(0),
                    )?
                    .collect::<Result<Vec<_>, _>>()?
            };
            for record in operations {
                let operation: Operation = serde_json::from_str(&record)?;
                // Operator request IDs cannot be recognized after deletion. Keep
                // their receipts so reusing one never becomes a new action.
                if operation.request.is_internal() {
                    tx.execute(
                        "DELETE FROM operations WHERE id=?1",
                        [operation.id.to_string()],
                    )?;
                }
            }
            instance.pruned_attempts = instance.pruned_attempts.saturating_add(1);
            tx.execute(
                "UPDATE instances SET record=?1 WHERE id=?2",
                params![serde_json::to_string(&instance)?, instance.id.to_string()],
            )?;
        }
        tx.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
