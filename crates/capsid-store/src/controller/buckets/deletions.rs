// Deletions of many objects at once, and those that wait for a ledger: an entry
// of a shard dropped the file, and whoever is still before that entry may read
// it. Such an object goes once the shard is trimmed past the entry, the shard
// that it was split from is gone, and no snapshot names it. An object that
// several shards share waits for each that asked.

use capsid_core::{Category, range};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    BucketId, ProjectId, ShardId,
    bucket::{self, Bucket, Conditions, Deletion, Dropped, MAX_DELETE, Refused},
};
use rusqlite::{Connection, params};

use super::{get_object, remove_object};
use crate::{
    controller::{
        ControllerStore,
        ledgers::{self, find_numbered},
    },
    named,
    scope::Scope,
};

const PUT_DELETION: &str = "
    INSERT INTO bucket_deletions (bucket, object_key, shard, entry) VALUES (?1, ?2, ?3, ?4)
    ON CONFLICT(bucket, object_key, shard) DO UPDATE SET entry = MAX(entry, excluded.entry)";

const DELETE_DELETIONS: &str = "DELETE FROM bucket_deletions WHERE bucket = ?1 AND object_key = ?2";

const DELETE_BUCKET_DELETIONS: &str = "DELETE FROM bucket_deletions WHERE bucket = ?1";

// A shard that is gone, or a ledger, holds nothing up.
const LIST_DUE: &str = "
    SELECT DISTINCT b.project, b.id, d.object_key
    FROM bucket_deletions d JOIN buckets b ON b.id = d.bucket
    WHERE NOT EXISTS (
            SELECT 1 FROM ledger_objects o
            WHERE o.bucket = d.bucket AND o.object_key = d.object_key)
        AND NOT EXISTS (
            SELECT 1 FROM bucket_deletions other
            JOIN ledger_shards s ON s.id = other.shard AND s.state <> 'removed'
            LEFT JOIN ledger_positions p ON p.shard = s.id
            WHERE other.bucket = d.bucket AND other.object_key = d.object_key
                AND (
                    COALESCE(json_extract(p.record, '$.first'), 0) <= other.entry
                    OR EXISTS (
                        SELECT 1 FROM ledger_shards parent
                        WHERE parent.ledger = s.ledger AND parent.state <> 'removed'
                            AND parent.number = json_extract(s.record, '$.parent.shard'))))
    LIMIT ?1";

// The most objects that one sweep deletes.
const BATCH: u32 = 10_000;

pub(crate) fn forget(connection: &Connection, bucket: BucketId, key: &str) -> Result<()> {
    records::execute(connection, DELETE_DELETIONS, params![bucket, key])?;
    Ok(())
}

pub(crate) fn forget_bucket(connection: &Connection, bucket: BucketId) -> Result<()> {
    records::execute(connection, DELETE_BUCKET_DELETIONS, [bucket])?;
    Ok(())
}

// Deletes the objects that waited for shards which are past them.
pub(crate) fn sweep(connection: &Connection) -> Result<()> {
    let due: Vec<(ProjectId, BucketId, String)> =
        records::rows(connection, LIST_DUE, [BATCH], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    for (project, bucket, key) in due {
        if let Some(object) = get_object(connection, bucket, &key)? {
            remove_object(connection, project, &object)?;
        }
    }
    Ok(())
}

// The shard whose entry dropped the files.
fn dropped_by(connection: &Connection, bucket: &Bucket, dropped: &Dropped) -> Result<ShardId> {
    let scope = Scope::Project(bucket.project);
    let ledger = named::find_named(connection, scope, dropped.ledger.as_str())?;
    Ok(find_numbered(connection, &ledger, dropped.shard)?.id)
}

fn delete(
    connection: &Connection,
    bucket: &Bucket,
    key: &str,
    conditions: &Conditions,
    entry: Option<(ShardId, u64)>,
    deletion: &mut Deletion,
) -> Result<()> {
    let current = get_object(connection, bucket.id, key)?;
    conditions.admit_write(current.as_ref())?;
    let Some(object) = current else {
        return Ok(());
    };

    if let Some((shard, index)) = entry {
        records::execute(
            connection,
            PUT_DELETION,
            params![bucket.id, key, shard, index],
        )?;
        deletion.waiting += 1;
    } else {
        ledgers::check_unkept(connection, bucket, key)?;
        remove_object(connection, bucket.project, &object)?;
        deletion.deleted += 1;
    }
    Ok(())
}

impl ControllerStore {
    // Deletes objects of a bucket if their conditions hold, or has them wait for
    // the shard that dropped them. A key without an object is no failure, and one
    // that is refused leaves the others.
    pub fn delete_objects(
        &mut self,
        target: BucketId,
        objects: &[(String, Conditions)],
        after: Option<&Dropped>,
    ) -> Result<Deletion> {
        range::check("the number of keys", objects.len(), 1..=MAX_DELETE)?;
        let tx = self.connection.write()?;
        let bucket: Bucket = named::find_named(&tx, self.scope, target)?;
        let entry = after
            .map(|dropped| Ok::<_, StoreError>((dropped_by(&tx, &bucket, dropped)?, dropped.index)))
            .transpose()?;
        let mut deletion = Deletion::default();
        for (key, conditions) in objects {
            bucket::validate_key(key)?;
            let deleted = delete(&tx, &bucket, key, conditions, entry, &mut deletion);
            let Err(error) = deleted else {
                continue;
            };
            let failure = error.category();
            if !matches!(failure, Category::Conflict | Category::PreconditionFailed) {
                return Err(error);
            }

            deletion.refused.push(Refused {
                key: key.clone(),
                failure,
                reason: error.to_string(),
            });
        }

        tx.commit()?;
        Ok(deletion)
    }
}
