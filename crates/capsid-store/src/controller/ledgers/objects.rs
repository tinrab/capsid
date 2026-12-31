// The bucket objects that ledgers' snapshots name, which can't be overwritten
// or deleted while a shard keeps such a snapshot.

use capsid_core::units::MINUTE_MS;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    LedgerId, ShardId,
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

const PUT_LEDGER_OBJECT: &str = "
    INSERT INTO ledger_objects (shard, snapshot, bucket, object_key, etag, kept_at)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(shard, snapshot, bucket, object_key) DO UPDATE SET
        etag = excluded.etag, kept_at = excluded.kept_at";

const OBJECT_KEEPER: &str = "
    SELECT json_extract(s.record, '$.name') || '/' || s.number, o.snapshot
    FROM ledger_objects o
    JOIN ledger_shards s ON s.id = o.shard
    WHERE o.bucket = ?1 AND o.object_key = ?2
    ORDER BY o.snapshot
    LIMIT 1";

const BUCKET_KEEPER: &str = "
    SELECT json_extract(s.record, '$.name') || '/' || s.number, o.snapshot, o.object_key
    FROM ledger_objects o
    JOIN ledger_shards s ON s.id = o.shard
    WHERE o.bucket = ?1
    ORDER BY o.object_key
    LIMIT 1";

const DELETE_OLDER_OBJECTS: &str = "DELETE FROM ledger_objects WHERE shard = ?1 AND snapshot < ?2";

// Those kept before `?1` for snapshots that no shard says it has. A shard that
// comes back from a backup says so at the end.
const DELETE_OVERDUE_OBJECTS: &str = "
    DELETE FROM ledger_objects
    WHERE kept_at <= ?1
        AND NOT EXISTS (
            SELECT 1 FROM ledger_shards s
            WHERE s.id = ledger_objects.shard
                AND (
                    json_extract(s.record, '$.restoring') = 1
                    OR EXISTS (
                        SELECT 1 FROM json_each(s.record, '$.snapshots') kept
                        WHERE json_extract(kept.value, '$.index') = ledger_objects.snapshot
                    )
                )
        )";

const DELETE_SHARD_OBJECTS: &str = "DELETE FROM ledger_objects WHERE shard = ?1";

const DELETE_LEDGER_OBJECTS: &str = "
    DELETE FROM ledger_objects
    WHERE shard IN (SELECT id FROM ledger_shards WHERE ledger = ?1)";

// Refuses to overwrite or delete `key` of `bucket` while a snapshot keeps it.
pub(crate) fn check_unkept(connection: &Connection, bucket: &Bucket, key: &str) -> Result<()> {
    let keeper: Option<(String, u64)> =
        records::row(connection, OBJECT_KEEPER, params![bucket.id, key], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    match keeper {
        Some((shard, snapshot)) => Err(StoreError::conflict(format!(
            "object {key} of bucket {} is kept by the snapshot of ledger shard {shard} at index {snapshot}",
            bucket.name
        ))),
        None => Ok(()),
    }
}

// Refuses to remove a bucket while a snapshot keeps one of its objects.
pub(crate) fn check_bucket_unkept(connection: &Connection, bucket: &Bucket) -> Result<()> {
    let keeper: Option<(String, u64, String)> =
        records::row(connection, BUCKET_KEEPER, [bucket.id], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    match keeper {
        Some((shard, snapshot, key)) => Err(StoreError::conflict(format!(
            "object {key} of bucket {} is kept by the snapshot of ledger shard {shard} at index {snapshot}",
            bucket.name
        ))),
        None => Ok(()),
    }
}

// Lets go of the objects of snapshots older than those that a shard keeps.
pub(crate) fn trim(
    connection: &Connection,
    shard: ShardId,
    snapshots: &[SnapshotRef],
) -> Result<()> {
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
pub(crate) fn release(connection: &Connection, shard: ShardId) -> Result<()> {
    records::execute(connection, DELETE_SHARD_OBJECTS, [shard])?;
    Ok(())
}

pub(crate) fn forget(connection: &Connection, ledger: LedgerId) -> Result<()> {
    records::execute(connection, DELETE_LEDGER_OBJECTS, [ledger])?;
    Ok(())
}

// Keeps `objects`, each at its ETag, for the snapshot of `shard` at `index`.
fn keep(
    connection: &Connection,
    shard: &Shard,
    index: u64,
    objects: &[SnapshotObject],
    now: UnixMillis,
) -> Result<()> {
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

        records::execute(
            connection,
            PUT_LEDGER_OBJECT,
            params![shard.id, index, found.id, object.key, current.etag(), now],
        )?;
    }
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
        keep(&tx, &shard, index, objects, now)?;
        tx.commit()
    }
}
