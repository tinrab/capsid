use capsid_core::{len_u64, units::MIB};
use capsid_database::{Result, records};
use capsid_model::{
    ProjectId,
    logs::{KEPT_OVERHEAD_BYTES, MAX_KEPT_MIB, RetainedLog},
    project::Limit,
};
use rusqlite::{Connection, params};

use crate::{
    controller::projects,
    scope::{Scope, in_scope},
};

macro_rules! kept {
    () => {
        "(SELECT project, position, bytes FROM completion_logs
            UNION ALL SELECT project, position, bytes FROM remote_attempt_logs)"
    };
}

const LAST_POSITION: &str = concat!("SELECT COALESCE(MAX(position), 0) FROM ", kept!());

const HELD_BYTES: &str = concat!(
    "SELECT COALESCE(SUM(bytes), 0) FROM ",
    kept!(),
    " WHERE ",
    in_scope!("?1")
);

// The newest log that doesn't fit, if those after it are kept.
const BEYOND: &str = concat!(
    "
    SELECT MAX(position) FROM (
        SELECT position, SUM(bytes) OVER (ORDER BY position DESC) AS held FROM ",
    kept!(),
    " WHERE ",
    in_scope!("?1"),
    ") WHERE held > ?2"
);

const DELETE_LOGS_THROUGH: [&str; 2] = [
    concat!(
        "DELETE FROM completion_logs WHERE position <= ?2 AND (",
        in_scope!("?1"),
        ")"
    ),
    concat!(
        "DELETE FROM remote_attempt_logs WHERE position <= ?2 AND (",
        in_scope!("?1"),
        ")"
    ),
];

// The top-level project whose tree keeps the most.
const LARGEST: &str = concat!(
    "
    SELECT substr(p.ancestry, 2, instr(substr(p.ancestry, 2), '/') - 1) AS top, SUM(k.bytes) AS held
    FROM ",
    kept!(),
    " k JOIN projects p ON p.id = k.project
    GROUP BY top ORDER BY held DESC LIMIT 1"
);

// Where a log goes in the order of both tables, and what it takes.
pub(crate) struct Entry {
    pub position: u64,

    pub bytes: u64,
}

pub(crate) fn entry(connection: &Connection, logs: [&RetainedLog; 2]) -> Result<Entry> {
    let last: u64 = records::one_row(connection, LAST_POSITION, [], |row| row.get(0))?;
    let text: u64 = logs.iter().map(|log| len_u64(log.bytes.len())).sum();
    Ok(Entry {
        position: last + 1,
        bytes: text + KEPT_OVERHEAD_BYTES,
    })
}

pub(crate) fn held_bytes(connection: &Connection, scope: Scope) -> Result<u64> {
    records::one_row(connection, HELD_BYTES, [scope.glob()], |row| row.get(0))
}

fn keep(connection: &Connection, scope: Scope, bytes: u64) -> Result<()> {
    let beyond: Option<u64> =
        records::one_row(connection, BEYOND, params![scope.glob(), bytes], |row| {
            row.get(0)
        })?;
    if let Some(beyond) = beyond {
        for delete in DELETE_LOGS_THROUGH {
            records::execute(connection, delete, params![scope.glob(), beyond])?;
        }
    }
    Ok(())
}

// Drops the oldest logs of a project and of those above it, as far as each may
// keep. If the cluster has too many, they come from the tree with the most.
pub(crate) fn trim(connection: &Connection, project: ProjectId) -> Result<()> {
    let terms = projects::terms(connection, project)?;
    for (index, level) in terms.levels.iter().enumerate() {
        if let Some(bound) = terms.level_limit(index, Limit::LogMib) {
            keep(
                connection,
                Scope::Subtree(level.project),
                bound.value.saturating_mul(MIB),
            )?;
        }
    }

    let most = MAX_KEPT_MIB * MIB;
    let total = held_bytes(connection, Scope::All)?;
    if total > most {
        let (top, held): (ProjectId, u64) = records::one_row(connection, LARGEST, [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
        keep(
            connection,
            Scope::Subtree(top),
            held.saturating_sub(total - most),
        )?;
    }
    Ok(())
}
