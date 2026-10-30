//! Bounded remote completion tails, addressed by instance and actual attempt.

use super::{ControllerStore, StoreError};
use crate::{
    domain::{AttemptId, InstanceId},
    execution::Completion,
    logs::{COMPLETION_RETENTION, RetainedLog},
};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_attempt_logs (
        attempt TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id),
        application TEXT NOT NULL, serial TEXT NOT NULL
    );",
    )?;
    Ok(())
}

impl ControllerStore {
    /// Commit output before a retry can supersede its reporting attempt.
    pub(super) fn retain_remote_completion(
        &mut self,
        instance: InstanceId,
        attempt: AttemptId,
        completion: &Completion,
    ) -> Result<(), StoreError> {
        completion.application.validate()?;
        completion.serial.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT INTO remote_attempt_logs VALUES(?1,?2,?3,?4) ON CONFLICT(attempt)
            DO UPDATE SET application=excluded.application,serial=excluded.serial",
            params![
                attempt.to_string(),
                instance.to_string(),
                serde_json::to_string(&completion.application)?,
                serde_json::to_string(&completion.serial)?
            ],
        )?;
        tx.execute(
            "DELETE FROM remote_attempt_logs WHERE rowid NOT IN (SELECT rowid FROM
            remote_attempt_logs ORDER BY rowid DESC LIMIT ?1)",
            [COMPLETION_RETENTION as i64],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn remote_completion_log(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
        serial: bool,
    ) -> Result<Option<RetainedLog>, StoreError> {
        let column = if serial { "serial" } else { "application" };
        let record: Option<String> = self
            .connection
            .query_row(
                &format!(
                    "SELECT {column} FROM remote_attempt_logs WHERE instance=?1 AND attempt=?2"
                ),
                params![instance.to_string(), attempt.to_string()],
                |r| r.get(0),
            )
            .optional()?;
        record
            .map(|record| {
                let log: RetainedLog = serde_json::from_str(&record)?;
                log.validate()?;
                Ok(log)
            })
            .transpose()
    }
}

#[cfg(test)]
mod tests;
