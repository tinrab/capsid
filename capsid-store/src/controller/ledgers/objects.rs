// The bucket objects that ledgers' snapshots name, which can't be overwritten
// or deleted while a ledger keeps such a snapshot.

use capsid_core::units::MINUTE_MS;
use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    LedgerId,
    bucket::{self, Bucket},
    ledger::{Ledger, SnapshotObject, SnapshotRef},
    time::UnixMillis,
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, buckets},
    named,
    scope::Scope,
};

// How long the objects of a snapshot that no report lists yet stay kept: the
// time its bytes may take to reach the sequencer after they were kept.
const UPLOAD_GRACE_MS: u64 = 15 * MINUTE_MS;

const KEEP: &str = "
    INSERT INTO ledger_objects (ledger, snapshot, bucket, object_key, etag, kept_at)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(ledger, snapshot, bucket, object_key) DO UPDATE SET
        etag = excluded.etag, kept_at = excluded.kept_at";

const KEEPER: &str = "
    SELECT l.name, o.snapshot FROM ledger_objects o
    JOIN ledgers l ON l.id = o.ledger
    WHERE o.bucket = ?1 AND o.object_key = ?2
    ORDER BY o.snapshot
    LIMIT 1";

const BUCKET_KEEPER: &str = "
    SELECT l.name, o.snapshot, o.object_key FROM ledger_objects o
    JOIN ledgers l ON l.id = o.ledger
    WHERE o.bucket = ?1
    ORDER BY o.object_key
    LIMIT 1";

// The rows of snapshots below the oldest one kept, and of snapshots no
// report lists whose grace has passed.
const KEPT: &str = "SELECT snapshot, kept_at FROM ledger_objects WHERE ledger = ?1";

const DROP_SNAPSHOT: &str = "DELETE FROM ledger_objects WHERE ledger = ?1 AND snapshot = ?2";

const DROP_LEDGER: &str = "DELETE FROM ledger_objects WHERE ledger = ?1";

// Refuses to overwrite or delete `key` of `bucket` while a snapshot keeps it.
pub(crate) fn check_unkept(connection: &Connection, bucket: &Bucket, key: &str) -> Result<()> {
    let keeper: Option<(String, u64)> =
        records::row(connection, KEEPER, params![bucket.id, key], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })?;
    match keeper {
        Some((ledger, snapshot)) => Err(StoreError::conflict(format!(
            "object {key} of bucket {} is kept by the snapshot of ledger {ledger} at index {snapshot}",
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
        Some((ledger, snapshot, key)) => Err(StoreError::conflict(format!(
            "object {key} of bucket {} is kept by the snapshot of ledger {ledger} at index {snapshot}",
            bucket.name
        ))),
        None => Ok(()),
    }
}

// Drops the objects of the snapshots a ledger no longer keeps, by what its
// sequencer reported at `now`.
pub(crate) fn sweep(
    connection: &Connection,
    ledger: LedgerId,
    snapshots: &[SnapshotRef],
    now: UnixMillis,
) -> Result<()> {
    let oldest = snapshots.first().map_or(0, |snapshot| snapshot.index);
    let kept: Vec<(u64, u64)> = records::rows(connection, KEPT, [ledger], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    for (snapshot, kept_at) in kept {
        let listed = snapshots.iter().any(|known| known.index == snapshot);
        let overdue = now.as_ms().saturating_sub(kept_at) >= UPLOAD_GRACE_MS;
        if snapshot < oldest || !listed && overdue {
            records::execute(connection, DROP_SNAPSHOT, params![ledger, snapshot])?;
        }
    }
    Ok(())
}

pub(crate) fn forget(connection: &Connection, ledger: LedgerId) -> Result<()> {
    records::execute(connection, DROP_LEDGER, [ledger])?;
    Ok(())
}

// Keeps `objects`, each at its ETag, for the snapshot of `ledger` at `index`.
pub(crate) fn keep(
    connection: &Connection,
    ledger: &Ledger,
    index: u64,
    objects: &[SnapshotObject],
    now: UnixMillis,
) -> Result<()> {
    for object in objects {
        let found: Bucket = named::find_named(
            connection,
            Scope::Project(ledger.project),
            object.bucket.as_str(),
        )?;
        let digest = bucket::parse_etag(&object.etag)?;
        let current = buckets::object(connection, found.id, &object.key)?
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
            KEEP,
            params![
                ledger.id,
                index,
                found.id,
                object.key,
                current.etag(),
                now.as_ms()
            ],
        )?;
    }
    Ok(())
}

impl ControllerStore {
    // Keeps the bucket objects that the snapshot of `ledger` at `index` names,
    // before the snapshot is stored; refuses if one is missing or has another
    // ETag.
    pub fn keep_snapshot_objects(
        &mut self,
        ledger: LedgerId,
        index: u64,
        objects: &[SnapshotObject],
        now: UnixMillis,
    ) -> Result<()> {
        let tx = self.connection.write()?;
        let ledger: Ledger = named::find_named(&tx, self.scope, ledger)?;
        keep(&tx, &ledger, index, objects, now)?;
        tx.commit()?;
        Ok(())
    }
}
