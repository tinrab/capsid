use rusqlite::{Connection, params};

use super::{ControllerStore, StoreError, records};
use crate::{
    domain::{AttemptId, InstanceId},
    execution::Completion,
    logs::{COMPLETION_RETENTION, RetainedLog},
};

const PUT_LOGS: &str = "
    INSERT INTO remote_attempt_logs (attempt, instance, application, serial)
    VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(attempt) DO UPDATE SET
        application = excluded.application, serial = excluded.serial";

const TRIM_LOGS: &str = "
    DELETE FROM remote_attempt_logs WHERE rowid NOT IN (
        SELECT rowid FROM remote_attempt_logs ORDER BY rowid DESC LIMIT ?1
    )";

const APPLICATION_LOG: &str =
    "SELECT application FROM remote_attempt_logs WHERE instance = ?1 AND attempt = ?2";

const SERIAL_LOG: &str =
    "SELECT serial FROM remote_attempt_logs WHERE instance = ?1 AND attempt = ?2";

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS remote_attempt_logs (
        attempt TEXT PRIMARY KEY, instance TEXT NOT NULL REFERENCES instances(id),
        application TEXT NOT NULL, serial TEXT NOT NULL
    );",
    )?;
    Ok(())
}

impl ControllerStore {
    pub(crate) fn retain_remote_completion(
        &mut self,
        instance: InstanceId,
        attempt: AttemptId,
        completion: &Completion,
    ) -> Result<(), StoreError> {
        completion.application.validate()?;
        completion.serial.validate()?;
        let tx = self.connection.write()?;
        tx.execute(
            PUT_LOGS,
            params![
                attempt,
                instance,
                records::encode(&completion.application)?,
                records::encode(&completion.serial)?
            ],
        )?;
        tx.execute(TRIM_LOGS, [COMPLETION_RETENTION as i64])?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn remote_completion_log(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
        serial: bool,
    ) -> Result<Option<RetainedLog>, StoreError> {
        let query = if serial { SERIAL_LOG } else { APPLICATION_LOG };
        let log: Option<RetainedLog> =
            records::get(&self.connection, query, params![instance, attempt])?;
        if let Some(log) = &log {
            log.validate()?;
        }
        Ok(log)
    }
}

#[cfg(test)]
mod tests;
