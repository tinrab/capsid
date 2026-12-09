use capsid_database::{
    Result,
    records::{self, decode, encode},
};
use capsid_model::{
    TokenId,
    access::Principal,
    activity::{Entry, MAX_ENTRIES, RETENTION_MS},
    time::UnixMillis,
};
use rusqlite::params;

use crate::{
    controller::{ControllerStore, projects},
    conversion::to_u64,
    scope::{Scope, in_scope},
};

const INSERT_ACTIVITY: &str = "
    INSERT INTO activity (at, project, principal, token, record)
    VALUES (?1, ?2, ?3, ?4, ?5)";

const PRUNE_ACTIVITY: &str = "DELETE FROM activity WHERE at < ?1 OR sequence <= ?2";

const LIST_ACTIVITY: &str = concat!(
    "SELECT activity.sequence, activity.record, projects.path FROM activity
            LEFT JOIN projects ON projects.id = activity.project
            WHERE (",
    in_scope!("activity.project", "?1"),
    ")
                AND (?2 IS NULL OR activity.token = ?2)
                AND (?3 IS NULL OR activity.principal = ?3)
                AND (?4 IS NULL OR activity.at >= ?4)
            ORDER BY activity.sequence DESC LIMIT ?5"
);

// Which entries a reader sees; the API narrows it to what the caller's role
// allows before the store runs it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    pub scope: Scope,

    pub token: Option<TokenId>,

    pub principal: Option<Principal>,

    pub since: Option<UnixMillis>,

    pub limit: u32,
}

impl ControllerStore {
    // Appends an entry and drops what is past the retention window or the
    // row limit, whichever is reached first.
    pub fn record_activity(&mut self, entry: &Entry) -> Result<u64> {
        let tx = self.connection.write()?;
        records::execute(
            &tx,
            INSERT_ACTIVITY,
            params![
                entry.at,
                entry.project,
                encode(&entry.principal)?,
                entry.token(),
                encode(entry)?,
            ],
        )?;
        let sequence = to_u64(tx.last_insert_rowid(), "activity sequence")?;
        records::execute(
            &tx,
            PRUNE_ACTIVITY,
            params![
                UnixMillis::from_ms(entry.at.as_ms().saturating_sub(RETENTION_MS)),
                sequence.saturating_sub(MAX_ENTRIES),
            ],
        )?;
        tx.commit()?;
        Ok(sequence)
    }

    // The newest entries that match, oldest first.
    pub fn list_activity(&self, filter: &Filter) -> Result<Vec<Entry>> {
        let principal = filter.principal.as_ref().map(encode).transpose()?;
        let mut statement = self.connection.prepare_cached(LIST_ACTIVITY)?;
        let rows = statement.query_map(
            params![
                filter.scope.glob(),
                filter.token,
                principal,
                filter.since,
                filter.limit,
            ],
            |row| {
                Ok((
                    row.get::<_, u64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        let home = self.home_path()?;
        let mut entries = rows
            .map(|row| {
                let (sequence, record, path) = row?;
                let mut entry: Entry = decode(&record)?;
                entry.sequence = sequence;
                entry.project_name = path.and_then(|path| projects::shown(&path, home.as_deref()));
                Ok(entry)
            })
            .collect::<Result<Vec<_>>>()?;
        entries.reverse();
        Ok(entries)
    }
}

#[cfg(test)]
mod tests;
