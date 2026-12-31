// The shards of ledgers: their records, what workers follow of them, and how far
// their logs go.

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::len_u64;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    LedgerId, NodeId, ProjectId, RequestId, ShardId,
    event::{Detail, Kind as EventKind},
    ledger::{
        FollowedShard, Ledger, NewShard, Position, Shard, ShardPage, ShardState, ShardStatus, State,
    },
    project::Limit,
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore, events,
        ledgers::{assignment, get, readers, routes::callers, update},
        projects::quota,
    },
    conversion::to_u32,
    named,
};

const INSERT_SHARD: &str = "
    INSERT INTO ledger_shards (id, ledger, project, number, version, state, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)";

const UPDATE_SHARD: &str =
    "UPDATE ledger_shards SET version = ?2, state = ?3, record = ?4 WHERE id = ?1";

const SHARD_BY_ID: &str = "SELECT record FROM ledger_shards WHERE id = ?1";

const SHARD_BY_NUMBER: &str = "SELECT record FROM ledger_shards WHERE ledger = ?1 AND number = ?2";

const LIST_ACTIVE_SHARDS: &str = "
    SELECT record FROM ledger_shards WHERE state = 'active' ORDER BY ledger, number";

const LIST_SHARDS: &str = "
    SELECT record FROM ledger_shards
    WHERE ledger = ?1 AND state <> 'removed'
    ORDER BY number";

const COUNT_SHARDS: &str = "
    SELECT COUNT(*) FROM ledger_shards WHERE ledger = ?1 AND state <> 'removed'";

const LIST_SHARDS_OF_REQUEST: &str = "
    SELECT record FROM ledger_shards
    WHERE ledger = ?1 AND json_extract(record, '$.request_id') = ?2
    ORDER BY number";

const LIST_SHARDS_AFTER_NUMBER: &str = "
    SELECT CAST(number AS TEXT), record FROM ledger_shards
    WHERE ledger = ?1 AND state <> 'removed' AND (?2 IS NULL OR number > ?2)
    ORDER BY number";

const LIST_SHARDS_AFTER_VERSION: &str = "
    SELECT CAST(version AS TEXT), record FROM ledger_shards
    WHERE ledger = ?1 AND version > ?2
    ORDER BY version";

const NEWEST_VERSION: &str = "
    SELECT MAX(
        COALESCE((SELECT MAX(version) FROM ledger_shards WHERE ledger = ?1), 0),
        COALESCE((SELECT json_extract(record, '$.forgotten') FROM ledgers WHERE id = ?1), 0)
    )";

const DELETE_POSITIONS: &str = "
    DELETE FROM ledger_positions
    WHERE shard IN (SELECT id FROM ledger_shards WHERE ledger = ?1)";

const DELETE_SHARDS: &str = "DELETE FROM ledger_shards WHERE ledger = ?1";

const POSITION: &str = "SELECT record FROM ledger_positions WHERE shard = ?1";

const PUT_POSITION: &str = "
    INSERT INTO ledger_positions (shard, record) VALUES (?1, ?2)
    ON CONFLICT(shard) DO UPDATE SET record = excluded.record";

const DELETE_POSITION: &str = "DELETE FROM ledger_positions WHERE shard = ?1";

// The ledgers whose shards worker `?1` keeps.
const LIST_KEPT_LEDGERS: &str = "
    SELECT DISTINCT ledger
    FROM ledger_shards
    WHERE state = 'active'
        AND (
            EXISTS (SELECT 1 FROM json_each(record, '$.replicas') WHERE value = ?1)
            OR EXISTS (SELECT 1 FROM json_each(record, '$.previous') WHERE value = ?1)
        )";

// What events say of a shard that comes back from a backup, of one whose sequencer
// doesn't start, and of one that ended.
const RESTORING: &str = "restoring";

const STOPPED: &str = "stopped";

const ENDED: &str = "ended";

pub(crate) const UNASSIGNED: &str = "the leader has not yet chosen its workers";

// The ledgers whose shards a worker has to know: those that its sandboxes bind
// and those that it keeps shards of.
fn followed(connection: &Connection, node: NodeId) -> Result<BTreeSet<LedgerId>> {
    let mut ledgers: BTreeSet<LedgerId> = records::values(connection, LIST_KEPT_LEDGERS, [node])?
        .into_iter()
        .collect();
    ledgers.extend(
        callers(connection)?
            .into_iter()
            .filter(|(_, workers)| workers.contains(&node))
            .map(|(ledger, _)| ledger),
    );
    let mut active = BTreeSet::new();
    for ledger in ledgers {
        if get(connection, ledger)?.is_some_and(|ledger| ledger.state == State::Active) {
            active.insert(ledger);
        }
    }
    Ok(active)
}

impl events::Evented for Shard {
    const KIND: EventKind = EventKind::LedgerShard;

    fn project(&self) -> ProjectId {
        self.project
    }

    fn object(&self) -> String {
        self.ledger.to_string()
    }

    fn name(&self) -> Option<String> {
        Some(self.label())
    }

    fn state(&self) -> String {
        if self.restoring {
            RESTORING.to_owned()
        } else if self.stopped.is_some() {
            STOPPED.to_owned()
        } else if self.ended.is_some() && self.state == ShardState::Active {
            ENDED.to_owned()
        } else {
            self.state.to_string()
        }
    }

    // A move is noted where its reason is known.
    fn details(before: Option<&Self>, after: &Self) -> Vec<Detail> {
        let known = before.and_then(|before| before.stopped.as_ref());
        events::new_reason(known, after.stopped.as_ref())
            .into_iter()
            .collect()
    }
}

// A shard that waits for its workers.
pub(crate) fn new_shard(ledger: &Ledger, number: u32) -> Shard {
    Shard {
        id: ShardId::new(),
        ledger: ledger.id,
        project: ledger.project,
        name: ledger.name.clone(),
        number,
        version: 0,
        note: None,
        parent: None,
        opened: false,
        request_id: None,
        state: ShardState::Active,
        ended: None,
        unneeded_since: None,
        epoch: 0,
        holder: None,
        generation: 0,
        sequencer: None,
        replicas: Vec::new(),
        previous: Vec::new(),
        segments: Vec::new(),
        snapshots: Vec::new(),
        copied_through: None,
        restoring: false,
        stopped: None,
        reopening: false,
        recovering: None,
        waiting: Some(UNASSIGNED.to_owned()),
        moved_at: UnixMillis::from_ms(0),
    }
}

pub(crate) fn active_shards(connection: &Connection) -> Result<Vec<Shard>> {
    records::list(connection, LIST_ACTIVE_SHARDS, [])
}

// The shards of a ledger, by number.
pub(crate) fn shards_of(connection: &Connection, ledger: LedgerId) -> Result<Vec<Shard>> {
    records::list(connection, LIST_SHARDS, [ledger])
}

pub(crate) fn get_shard(connection: &Connection, id: ShardId) -> Result<Option<Shard>> {
    records::get(connection, SHARD_BY_ID, [id])
}

pub(crate) fn get_numbered(
    connection: &Connection,
    ledger: LedgerId,
    number: u32,
) -> Result<Option<Shard>> {
    records::get(connection, SHARD_BY_NUMBER, params![ledger, number])
}

pub(crate) fn find_numbered(
    connection: &Connection,
    ledger: &Ledger,
    number: u32,
) -> Result<Shard> {
    get_numbered(connection, ledger.id, number)?
        .filter(|shard| shard.state != ShardState::Removed)
        .ok_or_else(|| {
            StoreError::missing(Resource::LedgerShard, format!("{}/{number}", ledger.name))
        })
}

fn newest_version(connection: &Connection, ledger: LedgerId) -> Result<u64> {
    records::one(connection, NEWEST_VERSION, [ledger])
}

fn next_version(connection: &Connection, ledger: LedgerId) -> Result<u64> {
    records::next_sequence(newest_version(connection, ledger)?, "versions of shards")
}

pub(crate) fn insert_shard(connection: &Connection, shard: &mut Shard) -> Result<()> {
    shard.version = next_version(connection, shard.ledger)?;
    records::execute(
        connection,
        INSERT_SHARD,
        params![
            shard.id,
            shard.ledger,
            shard.project,
            shard.number,
            shard.version,
            shard.state.as_str(),
            records::encode(shard)?
        ],
    )?;
    Ok(())
}

// Has the ledger count on past `number`, which a worker or an end knows of.
pub(crate) fn count_past(
    connection: &Connection,
    ledger: LedgerId,
    number: u32,
    now: UnixMillis,
) -> Result<()> {
    if let Some(mut ledger) = get(connection, ledger)?.filter(|ledger| ledger.next_shard <= number)
    {
        ledger.next_shard = number + 1;
        update(connection, &ledger, now)?;
    }
    Ok(())
}

// Writes a shard that changed, at a new version if those who follow its ledger
// have to know.
pub(crate) fn update_shard(
    connection: &Connection,
    shard: &mut Shard,
    now: UnixMillis,
) -> Result<()> {
    let before = get_shard(connection, shard.id)?;
    if before.as_ref() == Some(&*shard) {
        return Ok(());
    }

    if before
        .as_ref()
        .is_none_or(|before| FollowedShard::of(before) != FollowedShard::of(shard))
    {
        shard.version = next_version(connection, shard.ledger)?;
    }

    records::update(
        connection,
        UPDATE_SHARD,
        params![
            shard.id,
            shard.version,
            shard.state.as_str(),
            records::encode(shard)?
        ],
        Resource::LedgerShard,
        shard.label(),
    )?;
    events::record(connection, before.as_ref(), shard, now)
}

// Takes the shards of a ledger that is being removed, whose workers delete their
// entries once no route names them.
pub(crate) fn delete_shards(connection: &Connection, ledger: LedgerId) -> Result<()> {
    readers::forget_ledger(connection, ledger)?;
    records::execute(connection, DELETE_POSITIONS, [ledger])?;
    records::execute(connection, DELETE_SHARDS, [ledger])?;
    Ok(())
}

pub(crate) fn position(connection: &Connection, shard: ShardId) -> Result<Option<Position>> {
    records::get(connection, POSITION, [shard])
}

pub(crate) fn put_position(
    connection: &Connection,
    shard: ShardId,
    position: &Position,
) -> Result<()> {
    records::execute(
        connection,
        PUT_POSITION,
        params![shard, records::encode(position)?],
    )?;
    Ok(())
}

// What is known of how far a log goes no longer counts, since somebody accepted
// that its end is lost.
pub(crate) fn delete_position(connection: &Connection, shard: ShardId) -> Result<()> {
    records::execute(connection, DELETE_POSITION, [shard])?;
    Ok(())
}

// Adds `count` shards to a ledger.
pub(crate) fn grow(
    connection: &Connection,
    ledger: &mut Ledger,
    count: u32,
    complete: impl Fn(usize, &mut Shard),
) -> Result<Vec<Shard>> {
    let first = ledger.next_shard;
    let next = first
        .checked_add(count)
        .ok_or_else(|| StoreError::quota_exceeded("the numbers of the ledger's shards ran out"))?;
    let mut shards = Vec::new();
    for (index, number) in (first..next).enumerate() {
        let mut shard = new_shard(ledger, number);
        complete(index, &mut shard);
        insert_shard(connection, &mut shard)?;
        shards.push(shard);
    }

    ledger.next_shard = next;
    Ok(shards)
}

fn check_parent(connection: &Connection, ledger: &Ledger, new: &NewShard) -> Result<()> {
    let Some(parent) = new.parent else {
        return Ok(());
    };
    let shard = find_numbered(connection, ledger, parent.shard)?;
    if shard.epoch > parent.epoch {
        return Err(StoreError::conflict(format!(
            "shard {} is at epoch {}, so nobody can end it at epoch {}",
            shard.label(),
            shard.epoch,
            parent.epoch
        )));
    }
    Ok(())
}

impl ControllerStore {
    // Creates the shards that a program with `append` on the ledger asks for,
    // all or none. The same request answers with the same shards.
    pub fn create_shards(
        &mut self,
        ledger: LedgerId,
        request: RequestId,
        new: &[NewShard],
        now: UnixMillis,
    ) -> Result<Vec<Shard>> {
        NewShard::check_all(new)?;
        let held = self.held_since()?.is_some();
        let tx = self.connection.write()?;
        let mut ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        let made: Vec<Shard> =
            records::list(&tx, LIST_SHARDS_OF_REQUEST, params![ledger.id, request])?;
        if !made.is_empty() {
            let same = made.len() == new.len()
                && made
                    .iter()
                    .zip(new)
                    .all(|(shard, new)| (&shard.note, shard.parent) == (&new.note, new.parent));
            return if same {
                Ok(made)
            } else {
                Err(StoreError::conflict(
                    "the request ID created other shards of this ledger",
                ))
            };
        }

        if held {
            return Err(StoreError::busy(
                "the cluster's state was restored, and no shard is created until an operator accepts it",
            ));
        }

        if ledger.source.is_some() {
            return Err(StoreError::busy(
                "the ledger is still being copied from another",
            ));
        }

        let known: u64 = records::count(&tx, COUNT_SHARDS, [ledger.id])?;
        if known + len_u64(new.len()) > u64::from(ledger.max_shards) {
            return Err(StoreError::quota_exceeded(format!(
                "ledger {} has {known} shards and may have {}",
                ledger.name, ledger.max_shards
            )));
        }

        for new in new {
            check_parent(&tx, &ledger, new)?;
        }

        quota::admit_records(
            &tx,
            self.home,
            ledger.project,
            Limit::LedgerShards,
            len_u64(new.len()),
        )?;
        let count = to_u32(new.len(), "new shards")?;
        let shards = grow(&tx, &mut ledger, count, |index, shard| {
            shard.note.clone_from(&new[index].note);
            shard.parent = new[index].parent;
            shard.request_id = Some(request);
        })?;
        for shard in &shards {
            events::record(&tx, None, shard, now)?;
        }

        update(&tx, &ledger, now)?;
        tx.commit()?;
        Ok(shards)
    }

    // A ledger's shards by number, from after `after`, as far as a page goes.
    pub fn list_shards(&self, ledger: LedgerId, after: Option<u32>) -> Result<Vec<ShardStatus>> {
        let page: records::Page<Shard> = records::page(
            &self.connection,
            LIST_SHARDS_AFTER_NUMBER,
            params![ledger, after],
        )?;
        page.records
            .into_iter()
            .map(|shard| {
                Ok(ShardStatus {
                    position: position(&self.connection, shard.id)?,
                    assignment: assignment::get(&self.connection, shard.id, None)?,
                    readers: readers::of_shard(&self.connection, &shard)?,
                    shard,
                })
            })
            .collect()
    }

    pub fn find_shard(&self, ledger: LedgerId, number: u32) -> Result<Shard> {
        let ledger: Ledger = named::find_named(&self.connection, self.scope, ledger)?;
        find_numbered(&self.connection, &ledger, number)
    }

    // The shard of a ledger with this number, unless the leader never knew it or
    // has forgotten it.
    pub fn numbered_shard(&self, ledger: LedgerId, number: u32) -> Result<Option<Shard>> {
        Ok(get_numbered(&self.connection, ledger, number)?
            .filter(|shard| shard.state != ShardState::Removed))
    }

    pub fn ledger_shard(&self, id: ShardId) -> Result<Shard> {
        get_shard(&self.connection, id)?
            .ok_or_else(|| StoreError::missing(Resource::LedgerShard, id))
    }

    // The ledgers that a worker follows, each with its newest version.
    pub fn followed_ledgers(&self, node: NodeId) -> Result<BTreeMap<LedgerId, u64>> {
        followed(&self.connection, node)?
            .into_iter()
            .map(|ledger| Ok((ledger, newest_version(&self.connection, ledger)?)))
            .collect()
    }

    // The shards of a ledger that changed after version `after`, those that were
    // removed included, for worker `node`, which follows it.
    pub fn shards_after(&self, node: NodeId, ledger: LedgerId, after: u64) -> Result<ShardPage> {
        if !followed(&self.connection, node)?.contains(&ledger) {
            return Err(StoreError::denied(format!(
                "worker {node} has nothing to do with ledger {ledger}"
            )));
        }

        let record: Ledger = named::find_id(&self.connection, &ledger)?;
        let page: records::Page<Shard> = records::page(
            &self.connection,
            LIST_SHARDS_AFTER_VERSION,
            params![ledger, after],
        )?;
        Ok(ShardPage {
            forgotten: record.forgotten,
            next_shard: record.next_shard,
            shards: page.records.iter().map(FollowedShard::of).collect(),
            more: page.next.is_some(),
        })
    }
}
