use capsid_database::{Result, records};
use capsid_model::{
    AttemptId, InstanceId, Validate,
    execution::Completion,
    logs::{COMPLETION_RETENTION, LogStream, RetainedLog},
};
use rusqlite::params;

use crate::controller::ControllerStore;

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

impl ControllerStore {
    pub fn retain_remote_completion(
        &mut self,
        instance: InstanceId,
        attempt: AttemptId,
        completion: &Completion,
    ) -> Result<()> {
        completion.application.validate()?;
        completion.serial.validate()?;
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            PUT_LOGS,
            params![
                attempt,
                instance,
                records::encode(&completion.application)?,
                records::encode(&completion.serial)?
            ],
        )?;
        records::execute(&tx, TRIM_LOGS, [COMPLETION_RETENTION])?;
        tx.commit()?;
        Ok(())
    }

    pub fn get_remote_completion_log(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
        stream: LogStream,
    ) -> Result<Option<RetainedLog>> {
        let query = match stream {
            LogStream::Application => APPLICATION_LOG,
            LogStream::Serial => SERIAL_LOG,
        };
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
