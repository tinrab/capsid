//! Collection commits only after the worker has durably removed old resources.

use rusqlite::{TransactionBehavior, params};

use super::{ControllerStore, StoreError};
use crate::domain::{Attempt, AttemptId, InstanceId, Operation};
use crate::retention::{COLLECTION_BATCH, HISTORY_CAPACITY};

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
    instance: &crate::domain::Instance,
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
mod tests {
    use super::*;
    use crate::domain::{InstanceSpec, ObservedState, OperationKind, RequestId};
    use crate::restart::Origin;

    #[test]
    fn collection_batches_rotate_between_owners_with_large_histories()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let mut store = ControllerStore::open(&directory.path().join("controller.db"))?;
        for name in ["one", "two"] {
            let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
                "name":name, "image":"a".repeat(64), "argv":["/bin/false"], "env":{},
                "resources":crate::domain::ResourceLimits::default()
            }))?;
            let instance = store.create(RequestId::new(), spec)?.instance;
            for _ in 0..(HISTORY_CAPACITY + COLLECTION_BATCH) {
                let attempt = Attempt {
                    id: AttemptId::new(),
                    instance: instance.id,
                    observed: ObservedState::Stopped { outcome: None },
                };
                store.connection.execute_unreplicated(
                    "INSERT INTO attempt_history (id,instance,record) VALUES (?1,?2,?3)",
                    params![
                        attempt.id.to_string(),
                        instance.id.to_string(),
                        serde_json::to_string(&attempt)?
                    ],
                )?;
            }
        }
        let first = store.history_candidates(None)?;
        assert_eq!(first.len(), COLLECTION_BATCH);
        let second = store.history_candidates(Some(first[0].instance))?;
        assert_eq!(second.len(), COLLECTION_BATCH);
        assert_ne!(first[0].instance, second[0].instance);
        assert!(
            second
                .iter()
                .all(|attempt| attempt.instance == second[0].instance)
        );
        Ok(())
    }

    #[test]
    fn collection_bounds_history_and_internal_receipts_without_forgetting_operator_replay()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("controller.db");
        let mut store = ControllerStore::open(&path)?;
        let spec: InstanceSpec = serde_json::from_value(serde_json::json!({
            "name":"history", "image":"a".repeat(64), "argv":["/bin/false"], "env":{},
            "resources":crate::domain::ResourceLimits::default(), "restart":"on-failure"
        }))?;
        let creation = store.create(RequestId::new(), spec)?;
        let id = creation.instance.id;
        let stopped = ObservedState::Stopped {
            outcome: Some(cell_protocol::ExitOutcome::Code(17)),
        };
        let mut requests = Vec::new();
        for index in 0..HISTORY_CAPACITY {
            let instance = store.get("history")?;
            store.observe(id, instance.attempt, stopped.clone())?;
            let request = if index == 0 {
                RequestId::new()
            } else {
                RequestId::internal()
            };
            let tx = store.connection.transaction()?;
            let operation = super::super::request_in_transaction(
                &tx,
                id,
                request,
                OperationKind::Start,
                Origin::Policy { previous: &stopped },
            )?;
            tx.commit()?;
            requests.push(operation);
        }
        assert!(!store.history_has_capacity(id)?);
        let current = store.get("history")?;
        store.observe(id, current.attempt, stopped.clone())?;
        assert!(matches!(
            store.request(id, RequestId::new(), OperationKind::Start),
            Err(StoreError::Busy(_))
        ));
        let stop_request = RequestId::new();
        let stop = store.request(id, stop_request, OperationKind::Stop)?;
        let candidates = store.history_candidates(None)?;
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].id, creation.instance.attempt);
        store.prune_attempt(&candidates[0])?;
        let expired = store
            .attempt("history", creation.instance.attempt)
            .err()
            .ok_or("expired attempt still present")?
            .to_string();
        assert!(expired.contains("does not belong") && expired.contains("is not retained"));
        // Free another slot, then collect a policy-generated operation as well.
        store.request(id, RequestId::new(), OperationKind::Start)?;
        let old = store.history_candidates(None)?.remove(0);
        assert_eq!(old.id, requests[0].attempt.ok_or("missing attempt")?);
        store.prune_attempt(&old)?;
        let current = store.get("history")?;
        store.observe(id, current.attempt, stopped)?;
        store.request(id, RequestId::new(), OperationKind::Start)?;
        let old = store.history_candidates(None)?.remove(0);
        assert_eq!(old.id, requests[1].attempt.ok_or("missing attempt")?);
        store.prune_attempt(&old)?;
        drop(store);
        let mut store = ControllerStore::open(&path)?;
        assert_eq!(store.get("history")?.pruned_attempts, 3);
        assert!(store.operation(requests[0].id).is_ok());
        assert!(store.operation(requests[1].id).is_err());
        assert!(
            store
                .request(id, requests[0].request, OperationKind::Stop)
                .is_err()
        );
        assert!(
            store
                .request(id, requests[1].request, OperationKind::Stop)
                .is_err()
        );
        assert_eq!(
            store.request(id, stop_request, OperationKind::Stop)?.id,
            stop.id
        );
        assert_eq!(
            store.get("history")?.desired,
            crate::domain::DesiredState::Running
        );
        assert!(store.operation(creation.operation.id).is_ok());
        assert!(
            store
                .prune_attempt(&store.attempt("history", store.get("history")?.attempt)?)
                .is_err()
        );
        Ok(())
    }
    #[test]
    fn current_attempt_lookup_uses_an_index() -> Result<(), Box<dyn std::error::Error>> {
        let store = ControllerStore::open(std::path::Path::new(":memory:"))?;
        let mut query = store.connection.prepare(
            "EXPLAIN QUERY PLAN SELECT 1 FROM instances WHERE json_extract(record,'$.attempt')=?1",
        )?;
        let plan = query
            .query_map([AttemptId::new().to_string()], |row| {
                row.get::<_, String>(3)
            })?
            .collect::<Result<Vec<_>, _>>()?;
        assert!(
            plan.iter().any(|line| line.contains("SEARCH instances")),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(|line| line.contains("SCAN instances")),
            "{plan:?}"
        );
        Ok(())
    }
}
