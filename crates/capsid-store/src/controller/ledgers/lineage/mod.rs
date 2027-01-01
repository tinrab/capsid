// How the shards of a ledger follow one another: an end opens its successors, and
// a shard goes once nobody needs it.
//
// A child needs the entries of its parent until it has a snapshot of its own. A
// child that no end can name any more is of a split that never happened. Neither
// changes back, so rows that a restore brought back delay a removal and never
// cause one. A named reader of the ledger may need a shard for longer, and one
// that stands still doesn't keep it for ever.

use std::collections::BTreeMap;

use capsid_core::units::{DAY_MS, HOUR_MS};
use capsid_database::{Result, records};
use capsid_model::{
    LedgerId,
    ledger::{End, Parent, Shard, ShardState},
    time::UnixMillis,
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore,
    ledgers::{
        assignment, objects, readers,
        shards::{count_past, delete_position, get_numbered, update_shard},
    },
    offsite,
};

// Those of ledgers with a shard that may go some day. Lost ones are among them,
// since somebody may know more of them than the leader.
const LIST_RELATED_SHARDS: &str = "
    SELECT record FROM ledger_shards
    WHERE state <> 'removed'
        AND ledger IN (
            SELECT ledger FROM ledger_shards
            WHERE state = 'active'
                AND (
                    json_extract(record, '$.ended') IS NOT NULL
                    OR json_extract(record, '$.parent') IS NOT NULL
                        AND json_extract(record, '$.opened') IS NULL
                )
        )
    ORDER BY ledger, number";

// The index of an end that the leader knows from the successors it has heard of,
// so there may be others.
const INFERRED_END: u64 = 0;

// How long a shard that nobody needs is still there to read.
const UNNEEDED_TTL_MS: u64 = HOUR_MS;

// How long it waits for the ledger's readers.
const UNREAD_TTL_MS: u64 = DAY_MS;

// The end of a shard by the word of its sequencer.
pub(crate) fn known_end(shard: &Shard) -> Option<&End> {
    shard.ended.as_ref().filter(|end| end.index != INFERRED_END)
}

// What decides whether a shard may go.
#[derive(Debug, Clone, Copy)]
struct Place<'a> {
    parent: Option<Parent>,

    opened: bool,

    epoch: u64,

    // All of them, by the word of its sequencer.
    successors: Option<&'a [u32]>,

    // A majority of its replicas hold a snapshot of its own.
    saved: bool,
}

impl<'a> Place<'a> {
    fn of(shard: &'a Shard) -> Self {
        let served =
            shard.state == ShardState::Active && !shard.restoring && shard.recovering.is_none();
        Self {
            parent: shard.parent,
            opened: shard.opened,
            epoch: shard.epoch,
            successors: known_end(shard).map(|end| end.successors.as_slice()),
            saved: served && !shard.snapshots.is_empty(),
        }
    }
}

// What becomes of a shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Stays,

    // It ended, and nothing follows from its entries any more.
    Unneeded,

    // No end can name it any more, so it never takes an entry.
    Abandoned,
}

// What becomes of shard `number`, by the shards of its ledger that are there. A
// parent or a successor that isn't there may only be unknown yet.
fn fate(number: u32, shards: &BTreeMap<u32, Place<'_>>) -> Fate {
    let Some(shard) = shards.get(&number) else {
        return Fate::Stays;
    };
    if let Some(parent) = shard.parent.filter(|_| !shard.opened) {
        let named = shards.get(&parent.shard).is_none_or(|ahead| {
            ahead
                .successors
                .map_or(ahead.epoch <= parent.epoch, |successors| {
                    successors.contains(&number)
                })
        });
        return if named { Fate::Stays } else { Fate::Abandoned };
    }

    let Some(successors) = shard.successors else {
        return Fate::Stays;
    };
    let saved = |number: &u32| shards.get(number).is_some_and(|shard| shard.saved);
    if successors.iter().all(saved) {
        Fate::Unneeded
    } else {
        Fate::Stays
    }
}

// Has the successors of a shard that ended take entries. Their sequencers needn't
// ask that shard's any more, which will be gone some day.
pub(crate) fn open_successors(
    connection: &Connection,
    shard: &Shard,
    now: UnixMillis,
) -> Result<()> {
    for number in shard.ended.iter().flat_map(|end| &end.successors) {
        count_past(connection, shard.ledger, *number, now)?;
        if let Some(mut successor) = get_numbered(connection, shard.ledger, *number)? {
            successor.opened = true;
            update_shard(connection, &mut successor, now)?;
        }
    }
    Ok(())
}

// Has the parent of a shard that was opened ended, which a restored state may not
// know, and whose workers may have removed it since.
pub(crate) fn end_parent(connection: &Connection, shard: &Shard, now: UnixMillis) -> Result<()> {
    let Some(parent) = shard.parent else {
        return Ok(());
    };
    let Some(mut ahead) = get_numbered(connection, shard.ledger, parent.shard)? else {
        return Ok(());
    };
    let end = ahead.ended.get_or_insert_with(|| End {
        index: INFERRED_END,
        successors: Vec::new(),
    });
    if !end.successors.contains(&shard.number) {
        end.successors.push(shard.number);
        update_shard(connection, &mut ahead, now)?;
    }
    Ok(())
}

// Whether the end of its parent names a shard.
pub(crate) fn is_named(
    connection: &Connection,
    ledger: LedgerId,
    number: u32,
    parent: Option<Parent>,
) -> Result<bool> {
    let Some(parent) = parent else {
        return Ok(false);
    };
    let ahead = get_numbered(connection, ledger, parent.shard)?;
    Ok(ahead
        .and_then(|ahead| ahead.ended)
        .is_some_and(|end| end.successors.contains(&number)))
}

fn remove(connection: &Connection, shard: &mut Shard, now: UnixMillis) -> Result<()> {
    objects::forget_shard(connection, shard.id)?;
    delete_position(connection, shard.id)?;
    readers::forget_shard(connection, shard.id)?;
    assignment::forget_shard(connection, shard.id)?;
    shard.state = ShardState::Removed;
    shard.holder = None;
    shard.sequencer = None;
    shard.replicas.clear();
    shard.previous.clear();
    shard.segments.clear();
    shard.snapshots.clear();
    shard.restoring = false;
    shard.stopped = None;
    shard.recovering = None;
    shard.waiting = None;
    update_shard(connection, shard, now)
}

impl ControllerStore {
    // Removes the shards that nobody needs: those of splits that didn't happen, and
    // those that ended a while ago and whose successors have all that they need.
    pub fn remove_unneeded_shards(&mut self, now: UnixMillis) -> Result<()> {
        // Workers may still tell of shards that this state doesn't have.
        if self.held_since()?.is_some() {
            return Ok(());
        }

        let tx = self.connection.write()?;
        let mut ledgers: BTreeMap<LedgerId, Vec<Shard>> = BTreeMap::new();
        for shard in records::list::<Shard>(&tx, LIST_RELATED_SHARDS, [])? {
            ledgers.entry(shard.ledger).or_default().push(shard);
        }

        for mut shards in ledgers.into_values() {
            let places: BTreeMap<u32, Place<'_>> = shards
                .iter()
                .map(|shard| (shard.number, Place::of(shard)))
                .collect();
            let fates: Vec<Fate> = shards
                .iter()
                .map(|shard| fate(shard.number, &places))
                .collect();
            for (shard, fate) in shards.iter_mut().zip(fates) {
                let since = shard.unneeded_since;
                match fate {
                    Fate::Abandoned => remove(&tx, shard, now)?,
                    // A backup from before has less of its successors than they
                    // need without it.
                    Fate::Unneeded
                        if let Some(since) = since
                            && since.after(UNNEEDED_TTL_MS).reached_by(now)
                            && (since.after(UNREAD_TTL_MS).reached_by(now)
                                || readers::have_all(&tx, shard)?)
                            && offsite::covers(&tx, since)? =>
                    {
                        remove(&tx, shard, now)?;
                    }
                    Fate::Unneeded if since.is_none() => {
                        shard.unneeded_since = Some(now);
                        update_shard(&tx, shard, now)?;
                    }
                    Fate::Stays if since.is_some() => {
                        shard.unneeded_since = None;
                        update_shard(&tx, shard, now)?;
                    }
                    Fate::Stays | Fate::Unneeded => {}
                }
            }
        }

        tx.commit()
    }
}

#[cfg(test)]
mod tests;
