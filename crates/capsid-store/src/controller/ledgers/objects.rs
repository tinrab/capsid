// The bucket objects that ledgers' snapshots name, which can't be overwritten
// or deleted while a shard keeps such a snapshot.

use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::MINUTE_MS;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    BucketId, LedgerId, ShardId,
    bucket::{self, Bucket},
    ledger::{Ledger, Shard, SnapshotObject, SnapshotRef},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, buckets, ledgers::find_numbered},
    named,
    scope::Scope,
};

// How long the objects of a snapshot that no report lists yet stay kept: the
// time its bytes may take to reach the sequencer after they were kept.
const UPLOAD_GRACE_MS: u64 = 15 * MINUTE_MS;

const NEWEST_KEPT: &str = "SELECT snapshot FROM ledger_kept WHERE shard = ?1";

const PUT_KEPT: &str = "
    INSERT INTO ledger_kept (shard, snapshot, kept_at) VALUES (?1, ?2, ?3)
    ON CONFLICT(shard) DO UPDATE SET
        snapshot = MAX(snapshot, excluded.snapshot), kept_at = excluded.kept_at";

const LIST_KEPT_OBJECTS: &str =
    "SELECT bucket, object_key, since, until FROM ledger_objects WHERE shard = ?1";

// Without an `until` on either side, the longest of both has none.
const PUT_LEDGER_OBJECT: &str = "
    INSERT INTO ledger_objects (shard, bucket, object_key, since, until)
    VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(shard, bucket, object_key) DO UPDATE SET
        since = MIN(since, excluded.since), until = MAX(until, excluded.until)";

const SET_UNTIL: &str = "
    UPDATE ledger_objects SET until = ?4
    WHERE shard = ?1 AND bucket = ?2 AND object_key = ?3";

const OBJECT_KEEPER: &str = "
    SELECT json_extract(s.record, '$.name') || '/' || s.number
    FROM ledger_objects o
    JOIN ledger_shards s ON s.id = o.shard
    WHERE o.bucket = ?1 AND o.object_key = ?2
    LIMIT 1";

const BUCKET_KEEPER: &str = "
    SELECT json_extract(s.record, '$.name') || '/' || s.number, o.object_key
    FROM ledger_objects o
    JOIN ledger_shards s ON s.id = o.shard
    WHERE o.bucket = ?1
    ORDER BY o.object_key
    LIMIT 1";

// What a snapshot without objects leaves behind, unless a later one names some.
const END_OBJECTS: &str = "
    UPDATE ledger_objects SET until = ?2
    WHERE shard = ?1 AND until IS NULL AND since < ?2
        AND NOT EXISTS (SELECT 1 FROM ledger_kept WHERE shard = ?1 AND snapshot > ?2)";

const DELETE_OLDER_OBJECTS: &str = "DELETE FROM ledger_objects WHERE shard = ?1 AND until <= ?2";

// What only snapshots name that were announced before `?1` and that no shard says
// it has. A new sequencer, as after a restore, has to report first, and a shard
// that comes back from a backup says so at the end.
const DELETE_OVERDUE_OBJECTS: &str = "
    DELETE FROM ledger_objects
    WHERE until IS NULL AND EXISTS (
        SELECT 1 FROM ledger_kept k
        JOIN ledger_shards s ON s.id = k.shard
        JOIN ledger_positions p ON p.shard = k.shard
        WHERE k.shard = ledger_objects.shard AND k.kept_at <= ?1
            AND json_extract(p.record, '$.generation') = json_extract(s.record, '$.generation')
            AND COALESCE(json_extract(s.record, '$.restoring'), 0) = 0
            AND ledger_objects.since > (
                SELECT COALESCE(MAX(json_extract(kept.value, '$.index')), 0)
                FROM json_each(s.record, '$.snapshots') kept))";

const DELETE_SHARD_OBJECTS: &str = "DELETE FROM ledger_objects WHERE shard = ?1";

const DELETE_LEDGER_OBJECTS: &str = "
    DELETE FROM ledger_objects
    WHERE shard IN (SELECT id FROM ledger_shards WHERE ledger = ?1)";

const DELETE_SHARD_KEPT: &str = "DELETE FROM ledger_kept WHERE shard = ?1";

const DELETE_LEDGER_KEPT: &str = "
    DELETE FROM ledger_kept
    WHERE shard IN (SELECT id FROM ledger_shards WHERE ledger = ?1)";

fn kept(bucket: &Bucket, key: &str, shard: &str) -> StoreError {
    StoreError::conflict(format!(
        "object {key} of bucket {} is kept by a snapshot of ledger shard {shard}",
        bucket.name
    ))
}

// Refuses to overwrite or delete `key` of `bucket` while a snapshot keeps it.
pub(crate) fn check_unkept(connection: &Connection, bucket: &Bucket, key: &str) -> Result<()> {
    let keeper: Option<String> =
        records::value(connection, OBJECT_KEEPER, params![bucket.id, key])?;
    keeper.map_or(Ok(()), |shard| Err(kept(bucket, key, &shard)))
}

// Refuses to remove a bucket while a snapshot keeps one of its objects.
pub(crate) fn check_bucket_unkept(connection: &Connection, bucket: &Bucket) -> Result<()> {
    let keeper: Option<(String, String)> =
        records::row(connection, BUCKET_KEEPER, [bucket.id], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    keeper.map_or(Ok(()), |(shard, key)| Err(kept(bucket, &key, &shard)))
}

// Lets go of the objects of snapshots older than those that a shard keeps. Only a
// snapshot that names objects announces itself through `keep`.
pub(crate) fn trim(
    connection: &Connection,
    shard: ShardId,
    snapshots: &[SnapshotRef],
) -> Result<()> {
    let without = snapshots.iter().rev().take_while(|known| !known.objects);
    if let Some(first) = without.last() {
        records::execute(connection, END_OBJECTS, params![shard, first.index])?;
    }

    if let Some(oldest) = snapshots.first() {
        records::execute(
            connection,
            DELETE_OLDER_OBJECTS,
            params![shard, oldest.index],
        )?;
    }
    Ok(())
}

// Lets go of the objects of snapshots that no sequencer said it has, and whose
// grace has passed.
pub(crate) fn sweep_overdue(connection: &Connection, now: UnixMillis) -> Result<()> {
    records::execute(
        connection,
        DELETE_OVERDUE_OBJECTS,
        [now.before(UPLOAD_GRACE_MS)],
    )?;
    Ok(())
}

// Lets go of everything that a shard's snapshots named.
pub(crate) fn forget_shard(connection: &Connection, shard: ShardId) -> Result<()> {
    records::execute(connection, DELETE_SHARD_OBJECTS, [shard])?;
    records::execute(connection, DELETE_SHARD_KEPT, [shard])?;
    Ok(())
}

pub(crate) fn forget_ledger(connection: &Connection, ledger: LedgerId) -> Result<()> {
    records::execute(connection, DELETE_LEDGER_OBJECTS, [ledger])?;
    records::execute(connection, DELETE_LEDGER_KEPT, [ledger])?;
    Ok(())
}

// The objects that a snapshot of `shard` names, each at its ETag.
fn named_objects(
    connection: &Connection,
    shard: &Shard,
    objects: &[SnapshotObject],
) -> Result<BTreeSet<(BucketId, String)>> {
    let mut named = BTreeSet::new();
    for object in objects {
        let found: Bucket = named::find_named(
            connection,
            Scope::Project(shard.project),
            object.bucket.as_str(),
        )?;
        let digest = bucket::parse_etag(&object.etag)?;
        let current = buckets::get_object(connection, found.id, &object.key)?
            .ok_or_else(|| StoreError::missing(Resource::Object, object.key.clone()))?;
        if current.digest != digest {
            return Err(StoreError::conflict(format!(
                "object {} of bucket {} has ETag {}, not {}",
                object.key,
                found.name,
                current.etag(),
                object.etag
            )));
        }

        named.insert((found.id, object.key.clone()));
    }
    Ok(named)
}

// Keeps what the snapshot of `shard` at `index` names, by writing how that
// differs from the newest one before. A snapshot behind the newest, such as one of
// a holder that lost its claim or of a shard that lost its end, only adds: what
// the newest names stays kept.
fn keep(
    connection: &Connection,
    shard: ShardId,
    index: u64,
    named: BTreeSet<(BucketId, String)>,
    now: UnixMillis,
) -> Result<()> {
    let newest: Option<u64> = records::value(connection, NEWEST_KEPT, [shard])?;
    let ahead = newest.is_none_or(|newest| index > newest);
    let mut kept: BTreeMap<(BucketId, String), (u64, Option<u64>)> =
        records::rows(connection, LIST_KEPT_OBJECTS, [shard], |row| {
            Ok(((row.get(0)?, row.get(1)?), (row.get(2)?, row.get(3)?)))
        })?
        .into_iter()
        .collect();
    let until = (!ahead).then_some(index + 1);
    for (bucket, key) in named {
        let known = kept.remove(&(bucket, key.clone()));
        let covered = known.is_some_and(|(since, before)| {
            since <= index && before.is_none_or(|before| until.is_some_and(|until| until <= before))
        });
        if !covered {
            records::execute(
                connection,
                PUT_LEDGER_OBJECT,
                params![shard, bucket, key, index, until],
            )?;
        }
    }

    if ahead {
        for ((bucket, key), (_, until)) in kept {
            if until.is_none() {
                records::execute(connection, SET_UNTIL, params![shard, bucket, key, index])?;
            }
        }
    }

    records::execute(connection, PUT_KEPT, params![shard, index, now])?;
    Ok(())
}

impl ControllerStore {
    // Keeps the bucket objects that the snapshot of a shard at `index` names,
    // before the snapshot is stored; refuses if one is missing or has another
    // ETag.
    pub fn keep_snapshot_objects(
        &mut self,
        ledger: LedgerId,
        number: u32,
        index: u64,
        objects: &[SnapshotObject],
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        let shard = find_numbered(&tx, &ledger, number)?;
        let named = named_objects(&tx, &shard, objects)?;
        keep(&tx, shard.id, index, named, now)?;
        tx.commit()
    }
}
