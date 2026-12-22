use capsid_core::units::SECOND_MS;
use capsid_database::{Result, records, sql::Transactions};
use capsid_model::{
    AttemptId,
    time::{BootId, UnixMillis},
    usage::Span,
};
use rusqlite::{Connection, params};

use crate::WorkerJournal;

// How often the journal notes that attempts still hold their resources, for
// when the host goes down.
const SEE_INTERVAL_MS: u64 = 15 * SECOND_MS;

const HELD_BY_ATTEMPT: &str =
    "SELECT taken_at, released_at FROM attempts WHERE id = ?1 AND taken_at NOT NULL";

// The clock may have been set back since.
const RELEASE_ATTEMPT: &str = "
    UPDATE attempts SET released_at = MAX(?2, taken_at)
    WHERE id = ?1 AND taken_at NOT NULL AND released_at IS NULL";

const RELEASE_WHEN_SEEN: &str = "
    UPDATE attempts SET released_at = seen_at
    WHERE id = ?1 AND taken_at NOT NULL AND released_at IS NULL";

const HAS_UNSEEN: &str = "
    SELECT EXISTS(SELECT 1 FROM attempts
        WHERE released_at IS NULL AND seen_at <= ?2
            AND json_extract(record, '$.host_boot_id') = ?1)";

const SEE_ATTEMPTS: &str = "
    UPDATE attempts SET seen_at = ?2
    WHERE released_at IS NULL AND seen_at < ?2
        AND json_extract(record, '$.host_boot_id') = ?1";

// The earliest end that no controller has confirmed yet.
const EARLIEST_UNREPORTED: &str = "
    SELECT MIN(attempts.released_at) FROM execution_outbox
    JOIN attempts ON attempts.id = json_extract(execution_outbox.record, '$.instance.attempt')";

pub(crate) fn span(connection: &Connection, attempt: AttemptId) -> Result<Option<Span>> {
    records::row(connection, HELD_BY_ATTEMPT, [attempt], |row| {
        Ok(Span {
            from: row.get(0)?,
            to: row.get(1)?,
        })
    })
}

pub(crate) fn release(connection: &Connection, attempt: AttemptId, now: UnixMillis) -> Result<()> {
    records::execute(connection, RELEASE_ATTEMPT, params![attempt, now])?;
    Ok(())
}

impl WorkerJournal {
    // Ends an attempt that a reboot ended, when the journal last saw it.
    pub fn release_when_seen(&mut self, attempt: AttemptId) -> Result<()> {
        let tx = self.connection.write()?;
        records::execute(&tx, RELEASE_WHEN_SEEN, [attempt])?;
        Ok(tx.commit()?)
    }

    // Notes that the attempts of this boot still hold their resources.
    pub fn see_held(&mut self, boot: &BootId, now: UnixMillis) -> Result<()> {
        if !records::exists(
            &self.connection,
            HAS_UNSEEN,
            params![boot, now.before(SEE_INTERVAL_MS)],
        )? {
            return Ok(());
        }

        let tx = self.connection.write()?;
        records::execute(&tx, SEE_ATTEMPTS, params![boot, now])?;
        Ok(tx.commit()?)
    }

    // Up to when the controllers know of every attempt that ended, so that one
    // they believe open did hold its resources until then.
    pub fn settled_at(&self, now: UnixMillis) -> Result<UnixMillis> {
        let unreported: Option<Option<UnixMillis>> =
            records::value(&self.connection, EARLIEST_UNREPORTED, [])?;
        Ok(unreported.flatten().map_or(now, |ended| ended.min(now)))
    }
}
