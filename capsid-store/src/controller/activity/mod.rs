use capsid_model::{
    ProjectId,
    access::{Principal, TokenId},
    activity::{Entry, MAX_ENTRIES, RETENTION_MS},
    project,
    time::UnixMillis,
};
use rusqlite::params;

use crate::controller::{ControllerStore, StoreError};
use capsid_database::records::{decode, encode};

// Which entries a reader sees; the API narrows it to what the caller's role
// allows before the store runs it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Filter {
    pub project: Option<ProjectId>,

    pub token: Option<TokenId>,

    pub principal: Option<Principal>,

    pub since: Option<UnixMillis>,

    pub limit: u32,
}

impl ControllerStore {
    // Appends an entry and drops what is past the retention window or the
    // row limit, whichever is reached first.
    pub fn record_activity(&mut self, entry: &Entry) -> Result<u64, StoreError> {
        let tx = self.connection.write()?;
        tx.execute(
            "INSERT INTO activity (at, project, principal, token, record)
            VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                entry.at,
                entry.project,
                encode(&entry.principal)?,
                entry.token().map(|id| id.to_string()),
                encode(entry)?,
            ],
        )?;
        let sequence = u64::try_from(tx.last_insert_rowid()).unwrap_or_default();
        tx.execute(
            "DELETE FROM activity WHERE at < ?1 OR sequence <= ?2",
            params![
                UnixMillis::from_ms(entry.at.as_ms().saturating_sub(RETENTION_MS)),
                i64::try_from(sequence.saturating_sub(MAX_ENTRIES)).unwrap_or_default(),
            ],
        )?;
        tx.commit()?;
        Ok(sequence)
    }

    // The newest entries that match, oldest first.
    pub fn list_activity(&self, filter: &Filter) -> Result<Vec<Entry>, StoreError> {
        let principal = filter.principal.as_ref().map(encode).transpose()?;
        let mut statement = self.connection.prepare_cached(
            "SELECT activity.sequence, activity.record, projects.name FROM activity
            LEFT JOIN projects ON projects.id = activity.project
            WHERE (?1 IS NULL OR activity.project = ?1)
                AND (?2 IS NULL OR activity.token = ?2)
                AND (?3 IS NULL OR activity.principal = ?3)
                AND (?4 IS NULL OR activity.at >= ?4)
            ORDER BY activity.sequence DESC LIMIT ?5",
        )?;
        let rows = statement.query_map(
            params![
                filter.project,
                filter.token.map(|id| id.to_string()),
                principal,
                filter.since,
                filter.limit,
            ],
            |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            },
        )?;
        let mut entries = rows
            .map(|row| {
                let (sequence, record, project_name) = row?;
                let mut entry: Entry = decode(&record)?;
                entry.sequence = u64::try_from(sequence).unwrap_or_default();
                // `default` has no row in `projects`.
                entry.project_name = match entry.project {
                    Some(ProjectId::DEFAULT) => Some(project::DEFAULT.to_owned()),
                    _ => project_name,
                };
                Ok(entry)
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        entries.reverse();
        Ok(entries)
    }
}

#[cfg(test)]
mod tests;
