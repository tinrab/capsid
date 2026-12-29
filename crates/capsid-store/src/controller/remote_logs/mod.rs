use capsid_database::{Result, records};
use capsid_model::{
    AttemptId, InstanceId, Validate,
    execution::Completion,
    logs::{LogStream, RetainedLog},
};
use rusqlite::params;

use crate::controller::{ControllerStore, instances, kept_logs};

const PUT_LOGS: &str = "
    INSERT INTO remote_attempt_logs
        (attempt, instance, application, serial, project, position, bytes)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
    ON CONFLICT(attempt) DO UPDATE SET
        application = excluded.application, serial = excluded.serial, bytes = excluded.bytes";

const APPLICATION_LOG_BY_ATTEMPT: &str =
    "SELECT application FROM remote_attempt_logs WHERE instance = ?1 AND attempt = ?2";

const SERIAL_LOG_BY_ATTEMPT: &str =
    "SELECT serial FROM remote_attempt_logs WHERE instance = ?1 AND attempt = ?2";

impl ControllerStore {
    pub(crate) fn retain_remote_completion(
        &mut self,
        instance: InstanceId,
        attempt: AttemptId,
        completion: &Completion,
    ) -> Result<()> {
        completion.application.validate()?;
        completion.serial.validate()?;
        let tx = self.connection.write()?;
        let project = instances::find(&tx, instance)?.project;
        let entry = kept_logs::entry(&tx, [&completion.application, &completion.serial])?;
        records::execute(
            &tx,
            PUT_LOGS,
            params![
                attempt,
                instance,
                records::encode(&completion.application)?,
                records::encode(&completion.serial)?,
                project,
                entry.position,
                entry.bytes
            ],
        )?;
        kept_logs::trim(&tx, project)?;
        tx.commit()
    }

    pub fn get_remote_completion_log(
        &self,
        instance: InstanceId,
        attempt: AttemptId,
        stream: LogStream,
    ) -> Result<Option<RetainedLog>> {
        let query = match stream {
            LogStream::Application => APPLICATION_LOG_BY_ATTEMPT,
            LogStream::Serial => SERIAL_LOG_BY_ATTEMPT,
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
