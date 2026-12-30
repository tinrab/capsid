use capsid_database::{Result, records};
use capsid_model::time::UnixMillis;
use rusqlite::Connection;

use crate::{ReplicatedConnection, Transaction};

const HELD_SINCE: &str = "SELECT since FROM restore_hold";

const BEGIN_HOLD: &str = "INSERT OR REPLACE INTO restore_hold (id, since) VALUES (1, ?1)";

const END_HOLD: &str = "DELETE FROM restore_hold";

// The state may be older than what the hosts have, so until somebody accepts it,
// nothing is deleted because this state doesn't name it.
pub(crate) fn begin(connection: &Connection, now: UnixMillis) -> Result<()> {
    records::execute(connection, BEGIN_HOLD, [now])?;
    Ok(())
}

pub(crate) fn since(connection: &Connection) -> Result<Option<UnixMillis>> {
    records::value(connection, HELD_SINCE, [])
}

impl ReplicatedConnection {
    // When a restore or a rebuild made this state, until it is accepted.
    pub fn held_since(&self) -> Result<Option<UnixMillis>> {
        since(self)
    }
}

impl Transaction<'_> {
    pub fn end_hold(&self) -> Result<()> {
        records::execute(self, END_HOLD, [])?;
        Ok(())
    }
}
