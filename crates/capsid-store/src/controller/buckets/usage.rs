// What each bucket holds, counted as its objects change, since a count of all rows
// would make every write slower than the one before. Equal bytes in one project
// are stored once, and the bucket with the lowest ID that has them pays.

use capsid_database::{Result, records};
use capsid_model::{BucketId, ProjectId, bucket::Object};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};

const PAYER: &str = "SELECT MIN(bucket) FROM bucket_objects WHERE project = ?1 AND digest = ?2";

const ADD_OBJECT: &str =
    "UPDATE buckets SET objects = objects + 1, bytes = bytes + ?2 WHERE id = ?1";

const TAKE_OBJECT: &str =
    "UPDATE buckets SET objects = objects - 1, bytes = bytes - ?2 WHERE id = ?1";

const ADD_STORED: &str = "UPDATE buckets SET stored = stored + ?2 WHERE id = ?1";

const TAKE_STORED: &str = "UPDATE buckets SET stored = stored - ?2 WHERE id = ?1";

// Counts again what the buckets of a project pay for.
const COUNT_STORED: &str = "
    UPDATE buckets SET stored = (
        SELECT COALESCE(SUM(bytes), 0) FROM (
            SELECT MIN(bucket) AS payer, MAX(bytes) AS bytes FROM bucket_objects
            WHERE project = ?1
            GROUP BY digest)
        WHERE payer = buckets.id)
    WHERE project = ?1";

fn payer(
    connection: &Connection,
    project: ProjectId,
    digest: &ContentDigest,
) -> Result<Option<BucketId>> {
    Ok(records::value(connection, PAYER, params![project, digest])?.flatten())
}

// Makes a change of the objects of `project` with these bytes, and moves what is
// paid for them if another bucket has to.
pub(crate) fn paid(
    connection: &Connection,
    project: ProjectId,
    digest: &ContentDigest,
    bytes: u64,
    change: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let before = payer(connection, project, digest)?;
    change()?;
    let after = payer(connection, project, digest)?;
    if before == after {
        return Ok(());
    }

    for (statement, bucket) in [(TAKE_STORED, before), (ADD_STORED, after)] {
        if let Some(bucket) = bucket {
            records::execute(connection, statement, params![bucket, bytes])?;
        }
    }
    Ok(())
}

pub(crate) fn added(connection: &Connection, object: &Object) -> Result<()> {
    records::execute(connection, ADD_OBJECT, params![object.bucket, object.bytes])?;
    Ok(())
}

pub(crate) fn removed(connection: &Connection, object: &Object) -> Result<()> {
    records::execute(
        connection,
        TAKE_OBJECT,
        params![object.bucket, object.bytes],
    )?;
    Ok(())
}

// After a bucket was removed with all that it had.
pub(crate) fn recount(connection: &Connection, project: ProjectId) -> Result<()> {
    records::execute(connection, COUNT_STORED, [project])?;
    Ok(())
}
