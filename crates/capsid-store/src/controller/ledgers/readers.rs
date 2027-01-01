// The named readers of ledgers: services that bind one as `reader`, and how far
// each has read. A trim waits for them, and so does the removal of a shard that
// ended.
//
// What a reader said last counts, also if it is less than before. The position of
// one that nothing binds any more stays, and holds nothing back.

use std::collections::BTreeMap;

use capsid_database::{Result, StoreError, records};
use capsid_model::{
    LedgerId, Name, NodeId, ProjectId, ShardId,
    ledger::{Ledger, Reader, ReaderReport, Shard, ShardReader, ShardState},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        ledgers::{assignment, get_shard, lineage::known_end, shards::get_numbered},
    },
    named,
};

const LIST_READERS: &str = "
    SELECT json_extract(b.value, '$.reader'), w.name FROM workloads w
    JOIN workload_revisions r ON r.id = w.revision, json_each(r.record, '$.spec.ledgers') b
    WHERE w.name IS NOT NULL AND w.project = ?1 AND json_extract(b.value, '$.name') = ?2
        AND json_extract(b.value, '$.reader') IS NOT NULL
    ORDER BY 1";

const POSITION: &str =
    "SELECT COALESCE(MAX(position), 0) FROM ledger_readers WHERE shard = ?1 AND reader = ?2";

const LIST_POSITIONS: &str = "
    SELECT r.shard, r.position FROM ledger_readers r
    JOIN ledger_shards s ON s.id = r.shard
    WHERE s.ledger = ?1 AND r.reader = ?2";

const PUT_POSITION: &str = "
    INSERT INTO ledger_readers (shard, reader, position) VALUES (?1, ?2, ?3)
    ON CONFLICT(shard, reader) DO UPDATE SET position = excluded.position";

const DELETE_POSITIONS: &str = "DELETE FROM ledger_readers WHERE shard = ?1";

const DELETE_POSITIONS_OF_LEDGER: &str = "
    DELETE FROM ledger_readers
    WHERE shard IN (SELECT id FROM ledger_shards WHERE ledger = ?1)";

const BEHIND: &str = "
    SELECT COALESCE(SUM(MAX(
        json_extract(p.record, '$.next') - 1 - COALESCE(r.position, 0), 0)), 0)
    FROM ledger_shards s
    JOIN ledger_positions p ON p.shard = s.id
    LEFT JOIN ledger_readers r ON r.shard = s.id AND r.reader = ?2
    WHERE s.ledger = ?1 AND s.state <> 'removed'";

// The readers of a ledger by name, each with the workload that is it.
fn named_readers(
    connection: &Connection,
    project: ProjectId,
    ledger: &Name,
) -> Result<Vec<(Name, Name)>> {
    records::rows(connection, LIST_READERS, params![project, ledger], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
}

fn position(connection: &Connection, shard: ShardId, reader: &Name) -> Result<u64> {
    records::one(connection, POSITION, params![shard, reader])
}

pub(crate) fn positions(
    connection: &Connection,
    ledger: LedgerId,
    reader: &Name,
) -> Result<BTreeMap<ShardId, u64>> {
    let positions = records::rows(connection, LIST_POSITIONS, params![ledger, reader], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    Ok(positions.into_iter().collect())
}

pub(crate) fn has_any(connection: &Connection, ledger: &Ledger) -> Result<bool> {
    Ok(!named_readers(connection, ledger.project, &ledger.name)?.is_empty())
}

// Where the last of a shard's readers is, unless it has none.
fn floor(connection: &Connection, shard: &Shard) -> Result<Option<u64>> {
    let mut floor = None;
    for (reader, _) in named_readers(connection, shard.project, &shard.name)? {
        let position = position(connection, shard.id, &reader)?;
        floor = Some(floor.map_or(position, |floor: u64| floor.min(position)));
    }
    Ok(floor)
}

// Whether a reader at `position` has all of a shard, which gets no more.
pub(crate) fn has_all(shard: &Shard, position: u64) -> bool {
    known_end(shard).is_some_and(|end| end.index <= position)
}

// Whether no reader needs a shard any more.
pub(crate) fn have_all(connection: &Connection, shard: &Shard) -> Result<bool> {
    Ok(floor(connection, shard)?.is_none_or(|floor| has_all(shard, floor)))
}

pub(crate) fn forget_shard(connection: &Connection, shard: ShardId) -> Result<()> {
    records::execute(connection, DELETE_POSITIONS, [shard])?;
    Ok(())
}

pub(crate) fn forget_ledger(connection: &Connection, ledger: LedgerId) -> Result<()> {
    records::execute(connection, DELETE_POSITIONS_OF_LEDGER, [ledger])?;
    Ok(())
}

pub(crate) fn status(connection: &Connection, ledger: &Ledger) -> Result<Vec<Reader>> {
    named_readers(connection, ledger.project, &ledger.name)?
        .into_iter()
        .map(|(name, workload)| {
            Ok(Reader {
                behind: records::one(connection, BEHIND, params![ledger.id, name])?,
                name,
                workload,
            })
        })
        .collect()
}

pub(crate) fn of_shard(connection: &Connection, shard: &Shard) -> Result<Vec<ShardReader>> {
    named_readers(connection, shard.project, &shard.name)?
        .into_iter()
        .map(|(name, _)| {
            Ok(ShardReader {
                index: position(connection, shard.id, &name)?,
                assignment: assignment::get(connection, shard.id, Some(&name))?,
                name,
            })
        })
        .collect()
}

impl ControllerStore {
    // Takes how far a reader is. A shard that was removed a moment ago is no
    // mistake.
    pub fn report_reader(
        &mut self,
        ledger: LedgerId,
        reader: &Name,
        report: &ReaderReport,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        let known = positions(&tx, ledger.id, reader)?;
        for at in &report.positions {
            if at.shard >= ledger.next_shard {
                return Err(StoreError::invalid(format!(
                    "ledger {} never had a shard {}",
                    ledger.name, at.shard
                )));
            }

            let kept = get_numbered(&tx, ledger.id, at.shard)?
                .filter(|shard| shard.state != ShardState::Removed);
            let Some(shard) = kept else {
                continue;
            };
            if known.get(&shard.id) != Some(&at.index) {
                records::execute(&tx, PUT_POSITION, params![shard.id, reader, at.index])?;
            }
        }
        tx.commit()
    }

    // How far a trim of a shard may go for its readers, by the question of the
    // worker that sequences it.
    pub fn reader_floor(&self, node: NodeId, shard: ShardId) -> Result<Option<u64>> {
        let shard = get_shard(&self.connection, shard)?
            .filter(|shard| shard.sequencer == Some(node))
            .ok_or_else(|| StoreError::denied("the worker doesn't sequence the shard"))?;
        floor(&self.connection, &shard)
    }
}
