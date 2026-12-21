use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::MIB;
use capsid_database::{Resource, Result, StoreError, records, target::Target};
use capsid_model::{
    BucketId, Name, ProjectId, RequestId,
    bucket::{
        self, Binding, Bucket, Conditions, CopyObject, Inspection, ListQuery, Listing, MAX_OBJECTS,
        Object, Write,
    },
    cluster::Labels,
    kind::Owned,
    profile::Ceiling,
    project::{Limit, Usage},
    time::UnixMillis,
    usage::{MILLI, Meter},
};
use capsid_protocol::ContentDigest;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, ledgers, measures,
        metering::{self, Owner},
        projects::{quota, terms_for},
    },
    named::{self, Named},
    receipts::{self, RequestKind},
    scope::{Scope, in_projects, in_scope},
};

const INSERT: &str = "INSERT INTO buckets (id, project, name, record) VALUES (?1, ?2, ?3, ?4)";

const DELETE: &str = "DELETE FROM buckets WHERE id = ?1";

const NAME_TAKEN: &str = "SELECT EXISTS(SELECT 1 FROM buckets WHERE name = ?1 AND project = ?2)";

const LIST: &str = concat!(
    "SELECT record FROM buckets WHERE ",
    in_scope!("?1"),
    " ORDER BY name"
);

const OBJECT: &str = "SELECT record FROM bucket_objects WHERE bucket = ?1 AND object_key = ?2";

const PUT_OBJECT: &str = "
    INSERT INTO bucket_objects (bucket, object_key, project, digest, bytes, record)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(bucket, object_key) DO UPDATE SET
        digest = excluded.digest, bytes = excluded.bytes, record = excluded.record";

const DELETE_OBJECT: &str = "DELETE FROM bucket_objects WHERE bucket = ?1 AND object_key = ?2";

const DELETE_OBJECTS: &str = "DELETE FROM bucket_objects WHERE bucket = ?1";

// Keys after `?2` that start with `?3`, in the order of their bytes.
const PAGE: &str = "
    SELECT record FROM bucket_objects
    WHERE bucket = ?1 AND object_key > ?2 AND substr(object_key, 1, length(?3)) = ?3
    ORDER BY object_key
    LIMIT ?4";

const COUNT_OBJECTS: &str = "SELECT COUNT(*) FROM bucket_objects WHERE project = ?1";

const BUCKET_TOTALS: &str =
    "SELECT COUNT(*), COALESCE(SUM(bytes), 0) FROM bucket_objects WHERE bucket = ?1";

const PROJECT_HAS_BLOB: &str =
    "SELECT EXISTS(SELECT 1 FROM bucket_objects WHERE project = ?1 AND digest = ?2)";

const BUCKET_HAS_BLOB: &str =
    "SELECT EXISTS(SELECT 1 FROM bucket_objects WHERE bucket = ?1 AND digest = ?2)";

const BLOBS: &str = "SELECT DISTINCT project, digest, bytes FROM bucket_objects";

// A project's objects share equal blobs, so each counts once for it.
const STORED: &str = concat!(
    "SELECT COALESCE(SUM(bytes), 0) FROM (
        SELECT DISTINCT project, digest, bytes FROM bucket_objects WHERE ",
    in_projects!("?1"),
    ")"
);

const ALL_BUCKETS: &str = "SELECT record FROM buckets ORDER BY rowid";

const OBJECT_SIZES: &str =
    "SELECT bucket, project, digest, bytes FROM bucket_objects ORDER BY bucket, object_key";

// Instances that are not removed, pending runs, the revisions of workloads
// that still have a name, and the versions of scripts that are not removed
// bind a bucket.
const BINDINGS: &str = "
    SELECT
        (SELECT COUNT(*) FROM instances, json_each(instances.record, '$.spec.buckets')
            WHERE json_extract(json_each.value, '$.bucket') = ?1
                AND instances.state <> 'removed')
        + (SELECT COUNT(*) FROM run_intents, json_each(run_intents.record, '$.run.buckets')
            WHERE run_intents.project = ?3
                AND json_extract(json_each.value, '$.name') = ?2
                AND json_extract(run_intents.record, '$.state.kind') = 'pending')
        + (SELECT COUNT(*) FROM workload_revisions r
            JOIN workloads w ON w.id = r.workload,
            json_each(r.record, '$.spec.buckets')
            WHERE w.project = ?3 AND w.name IS NOT NULL
                AND json_extract(json_each.value, '$.name') = ?2)
        + (SELECT COUNT(*) FROM script_versions v
            JOIN scripts s ON s.id = v.script,
            json_each(v.record, '$.spec.buckets')
            WHERE s.project = ?3 AND s.removed_at IS NULL AND json_each.value = ?2)";

const SCRIPT_BINDS: &str = "
    SELECT EXISTS(SELECT 1 FROM script_versions v
        JOIN scripts s ON s.id = v.script,
        json_each(v.record, '$.spec.buckets')
        WHERE s.project = ?1 AND s.removed_at IS NULL AND json_each.value = ?2)";

// The rows a listing reads at a time while it skips the keys under a common
// prefix.
const PAGE_ROWS: u32 = 1_000;

impl Named for Bucket {
    type Id = BucketId;

    const RESOURCE: Resource = Resource::Bucket;

    const BY_ID: &'static str = concat!(
        "SELECT record FROM buckets WHERE id = ?1 AND (",
        in_scope!("?2"),
        ")"
    );

    const BY_NAME: &'static str = concat!(
        "SELECT record FROM buckets WHERE name = ?1 AND (",
        in_scope!("?2"),
        ")"
    );
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Receipt {
    Create { name: String, bucket: Bucket },

    Remove { target: String, bucket: Bucket },
}

// Who a bucket's meters bill.
fn owner(bucket: &Bucket) -> Owner {
    Owner::new(
        bucket.project,
        "bucket",
        bucket.id,
        bucket.name.as_str(),
        &Labels::default(),
    )
}

pub(crate) fn object(
    connection: &Connection,
    bucket: BucketId,
    key: &str,
) -> Result<Option<Object>> {
    records::get(connection, OBJECT, params![bucket, key])
}

fn missing(bucket: &Bucket, key: &str) -> StoreError {
    StoreError::missing(Resource::Object, format!("{}/{key}", bucket.name))
}

fn save(connection: &Connection, bucket: &Bucket, object: &Object) -> Result<()> {
    records::execute(
        connection,
        PUT_OBJECT,
        params![
            bucket.id,
            object.key,
            bucket.project,
            object.digest,
            object.bytes,
            records::encode(object)?
        ],
    )?;
    Ok(())
}

// Whether the project may keep one more object of `bytes`: under the
// profile's ceiling, the object cap, and, for bytes it doesn't hold yet,
// its `bucket_mib` quota at every level.
fn admit(
    connection: &Connection,
    home: Option<ProjectId>,
    bucket: &Bucket,
    digest: Option<&ContentDigest>,
    bytes: u64,
    new_key: bool,
) -> Result<()> {
    let project = bucket.project;
    terms_for(connection, project, home)?.check_object(bytes.div_ceil(MIB))?;
    if new_key && records::count(connection, COUNT_OBJECTS, [project])? >= MAX_OBJECTS {
        return Err(StoreError::quota_exceeded(format!(
            "a project keeps at most {MAX_OBJECTS} objects in its buckets"
        )));
    }

    let stored = match digest {
        Some(digest) => records::exists(connection, PROJECT_HAS_BLOB, params![project, digest])?,
        None => false,
    };
    if !stored {
        let needed = Usage {
            bucket_mib: bytes.div_ceil(MIB),
            ..Usage::default()
        };
        quota::admit(connection, home, project, &needed)?;
    }
    Ok(())
}

// Whether a write that `conditions` refuse is a retry of the write that made
// `current`, which then stands as its answer.
fn written_by(
    current: Option<&Object>,
    request: Option<RequestId>,
    digest: &ContentDigest,
) -> bool {
    current.is_some_and(|object| {
        request.is_some() && object.request == request && object.digest == *digest
    })
}

fn meter_write(connection: &Connection, bucket: &Bucket, now: UnixMillis) -> Result<()> {
    let mut meters = metering::Ledger::open(connection)?;
    meters.add(&owner(bucket), Meter::BucketWrites.into(), now, MILLI)?;
    meters.write(connection)
}

// The common prefix that `key` falls under: what follows `prefix` up to and
// including the first delimiter.
fn common_prefix(key: &str, prefix: &str, delimiter: Option<&str>) -> Option<String> {
    let delimiter = delimiter?;
    let rest = key.strip_prefix(prefix)?;
    let end = rest.find(delimiter)? + delimiter.len();
    Some(format!("{prefix}{}", &rest[..end]))
}

fn list(connection: &Connection, bucket: BucketId, query: &ListQuery) -> Result<Listing> {
    let (prefix, delimiter) = (query.prefix.as_str(), query.delimiter.as_deref());
    let limit = query.limit();
    let mut cursor = query.after.clone().unwrap_or_default();
    // A page that ended on a common prefix goes on after every key under it.
    let mut skipping = common_prefix(&cursor, prefix, delimiter);
    let mut listing = Listing::default();
    let mut entries = 0;
    let mut last = None;
    loop {
        let rows: Vec<Object> =
            records::list(connection, PAGE, params![bucket, cursor, prefix, PAGE_ROWS])?;
        let Some(final_row) = rows.last() else {
            return Ok(listing);
        };

        cursor.clone_from(&final_row.key);
        for object in rows {
            let common = common_prefix(&object.key, prefix, delimiter);
            if common.is_some() && common == skipping {
                continue;
            }

            if entries == limit {
                listing.next = last;
                return Ok(listing);
            }

            entries += 1;
            if let Some(common) = common {
                last = Some(common.clone());
                skipping = Some(common.clone());
                listing.prefixes.push(common);
            } else {
                last = Some(object.key.clone());
                listing.objects.push(object);
            }
        }
    }
}

// What the project and those below it keep in buckets.
pub(crate) fn stored_mib(connection: &Connection, scope: Scope) -> Result<u64> {
    let bytes: Option<u64> = records::value(connection, STORED, [scope.glob()])?;
    Ok(bytes.unwrap_or_default().div_ceil(MIB))
}

// Every bucket with what its objects hold, for the meter. A blob that several
// buckets of a project name counts for one of them.
pub(crate) fn sizes(connection: &Connection) -> Result<Vec<(Owner, u64)>> {
    let rows = records::rows(connection, OBJECT_SIZES, [], |row| {
        Ok((
            row.get::<_, BucketId>(0)?,
            (row.get::<_, ProjectId>(1)?, row.get::<_, String>(2)?),
            row.get::<_, u64>(3)?,
        ))
    })?;
    let mut sizes: BTreeMap<BucketId, (Bucket, u64)> =
        records::list::<Bucket>(connection, ALL_BUCKETS, [])?
            .into_iter()
            .map(|bucket| (bucket.id, (bucket, 0)))
            .collect();
    let mut counted = BTreeSet::new();
    for (id, blob, bytes) in rows {
        if counted.insert(blob)
            && let Some((_, size)) = sizes.get_mut(&id)
        {
            *size += bytes;
        }
    }
    Ok(sizes
        .into_values()
        .map(|(bucket, bytes)| (owner(&bucket), bytes))
        .collect())
}

pub(crate) fn pin(
    connection: &Connection,
    project: ProjectId,
    bindings: &mut [Binding],
) -> Result<()> {
    Binding::validate_all(bindings)?;
    for binding in bindings {
        let bucket: Bucket =
            named::find_named(connection, Scope::Project(project), binding.name.as_str())?;
        if binding.bucket.is_some_and(|pinned| pinned != bucket.id) {
            return Err(StoreError::conflict(format!(
                "bucket {} no longer names its pinned bucket",
                binding.name
            )));
        }

        binding.bucket = Some(bucket.id);
    }
    Ok(())
}

pub(crate) fn check(
    connection: &Connection,
    project: ProjectId,
    bindings: &[Binding],
) -> Result<()> {
    pin(connection, project, &mut bindings.to_vec())
}

fn bound(connection: &Connection, bucket: &Bucket) -> Result<bool> {
    Ok(records::count(
        connection,
        BINDINGS,
        params![bucket.id, bucket.name, bucket.project],
    )? != 0)
}

impl ControllerStore {
    pub fn create_bucket(
        &mut self,
        request: RequestId,
        name: &Name,
        now: UnixMillis,
    ) -> Result<Bucket> {
        bucket::validate_name(name)?;
        let project = self.project();
        let tx = self.connection.write()?;
        if let Some(bucket) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Bucket,
            request,
            |old: Receipt| match old {
                Receipt::Create { name: old, bucket } if old == name.as_str() => Some(bucket),
                _ => None,
            },
        )? {
            return Ok(bucket);
        }

        if records::exists(&tx, NAME_TAKEN, params![name, project])? {
            return Err(StoreError::conflict(format!(
                "bucket {name} exists already"
            )));
        }

        quota::admit_record(&tx, self.home, project, Limit::Buckets)?;
        let bucket = Bucket {
            id: BucketId::new(),
            project,
            name: name.clone(),
            created_by: self.actor.clone(),
            created_at: now,
        };
        records::execute(
            &tx,
            INSERT,
            params![bucket.id, project, name, records::encode(&bucket)?],
        )?;
        let receipt = Receipt::Create {
            name: name.to_string(),
            bucket: bucket.clone(),
        };
        receipts::insert(&tx, self.scope, RequestKind::Bucket, request, &receipt)?;
        tx.commit()?;
        Ok(bucket)
    }

    pub fn list_buckets(&self) -> Result<Vec<Bucket>> {
        records::list(&self.connection, LIST, [self.scope.glob()])
    }

    pub fn find_bucket(&self, target: impl Into<Target<BucketId>>) -> Result<Bucket> {
        named::find_named(&self.connection, self.scope, target)
    }

    pub fn inspect_bucket(&self, target: impl Into<Target<BucketId>>) -> Result<Inspection> {
        let bucket = self.find_bucket(target)?;
        let (objects, bytes) =
            records::one_row(&self.connection, BUCKET_TOTALS, [bucket.id], |row| {
                Ok((row.get::<_, u64>(0)?, row.get::<_, u64>(1)?))
            })?;
        Ok(Inspection {
            owner: self.owner_of(Owned::Bucket(bucket.id))?,
            bucket,
            objects,
            bytes,
        })
    }

    // Removes a bucket that nothing binds, with its objects; the controllers
    // sweep the blobs that no other object names.
    pub fn remove_bucket(
        &mut self,
        target: impl Into<Target<BucketId>>,
        request: RequestId,
    ) -> Result<Bucket> {
        let target = target.into();
        let tx = self.connection.write()?;
        if let Some(bucket) = receipts::replay(
            &tx,
            self.scope,
            RequestKind::Bucket,
            request,
            |old: Receipt| match old {
                Receipt::Remove {
                    target: old,
                    bucket,
                } if target.to_string() == old => Some(bucket),
                _ => None,
            },
        )? {
            return Ok(bucket);
        }

        let bucket: Bucket = named::find_named(&tx, self.scope, &target)?;
        if bound(&tx, &bucket)? {
            return Err(StoreError::conflict(
                "bucket is still bound by a retained sandbox, pending run, or workload",
            ));
        }

        ledgers::check_bucket_unkept(&tx, &bucket)?;

        records::execute(&tx, DELETE_OBJECTS, [bucket.id])?;
        records::execute(&tx, DELETE, [bucket.id])?;
        receipts::insert(
            &tx,
            self.scope,
            RequestKind::Bucket,
            request,
            &Receipt::Remove {
                target: target.to_string(),
                bucket: bucket.clone(),
            },
        )?;
        measures::forget(&tx, &bucket.id.to_string())?;
        tx.commit()?;
        Ok(bucket)
    }

    // Refuses an object of `bytes` that the profile or the quota would refuse,
    // before its bytes are sent, and answers the most one object may hold.
    pub fn admit_bucket_object(
        &self,
        target: impl Into<Target<BucketId>>,
        digest: Option<&ContentDigest>,
        bytes: Option<u64>,
    ) -> Result<(Bucket, u64)> {
        let bucket = self.find_bucket(target)?;
        if let Some(bytes) = bytes {
            admit(&self.connection, self.home, &bucket, digest, bytes, false)?;
        }

        let terms = terms_for(&self.connection, bucket.project, self.home)?;
        Ok((
            bucket,
            terms.ceiling(Ceiling::ObjectMib).saturating_mul(MIB),
        ))
    }

    // Records an object whose blob a majority of controllers hold.
    pub fn put_object(
        &mut self,
        target: impl Into<Target<BucketId>>,
        write: &Write,
        request: Option<RequestId>,
        now: UnixMillis,
    ) -> Result<Object> {
        write.validate()?;
        let tx = self.connection.write()?;
        let bucket: Bucket = named::find_named(&tx, self.scope, target)?;
        let current = object(&tx, bucket.id, &write.key)?;
        if let Err(error) = write.conditions.admit_write(current.as_ref()) {
            if written_by(current.as_ref(), request, &write.digest) {
                return current.ok_or_else(|| missing(&bucket, &write.key));
            }
            return Err(error.into());
        }

        if current.is_some() {
            ledgers::check_unkept(&tx, &bucket, &write.key)?;
        }

        admit(
            &tx,
            self.home,
            &bucket,
            Some(&write.digest),
            write.bytes,
            current.is_none(),
        )?;
        let object = Object {
            bucket: bucket.id,
            key: write.key.clone(),
            digest: write.digest.clone(),
            bytes: write.bytes,
            content_type: write.content_type.clone(),
            metadata: write.metadata.clone(),
            written_at: now,
            request,
        };
        save(&tx, &bucket, &object)?;
        meter_write(&tx, &bucket, now)?;
        tx.commit()?;
        Ok(object)
    }

    // Writes another object's blob under a new key: no bytes move.
    pub fn copy_object(
        &mut self,
        target: impl Into<Target<BucketId>>,
        copy: &CopyObject,
        request: Option<RequestId>,
        now: UnixMillis,
    ) -> Result<Object> {
        copy.validate()?;
        let tx = self.connection.write()?;
        let bucket: Bucket = named::find_named(&tx, self.scope, target)?;
        let source_bucket: Bucket = named::find_named(
            &tx,
            Scope::Project(bucket.project),
            copy.source_bucket.as_str(),
        )?;
        let source = object(&tx, source_bucket.id, &copy.source_key)?
            .ok_or_else(|| missing(&source_bucket, &copy.source_key))?;
        let current = object(&tx, bucket.id, &copy.key)?;
        if let Err(error) = copy.conditions.admit_write(current.as_ref()) {
            if written_by(current.as_ref(), request, &source.digest) {
                return current.ok_or_else(|| missing(&bucket, &copy.key));
            }
            return Err(error.into());
        }

        if current.is_some() {
            ledgers::check_unkept(&tx, &bucket, &copy.key)?;
        }

        admit(
            &tx,
            self.home,
            &bucket,
            Some(&source.digest),
            source.bytes,
            current.is_none(),
        )?;
        let object = Object {
            bucket: bucket.id,
            key: copy.key.clone(),
            digest: source.digest,
            bytes: source.bytes,
            content_type: copy.content_type.clone().unwrap_or(source.content_type),
            metadata: copy.metadata.clone().unwrap_or(source.metadata),
            written_at: now,
            request,
        };
        save(&tx, &bucket, &object)?;
        meter_write(&tx, &bucket, now)?;
        tx.commit()?;
        Ok(object)
    }

    pub fn find_object(&self, target: impl Into<Target<BucketId>>, key: &str) -> Result<Object> {
        let bucket = self.find_bucket(target)?;
        object(&self.connection, bucket.id, key)?.ok_or_else(|| missing(&bucket, key))
    }

    // Deletes the object, if there is one and the conditions hold. Returns
    // what it deleted.
    pub fn delete_object(
        &mut self,
        target: impl Into<Target<BucketId>>,
        key: &str,
        conditions: &Conditions,
    ) -> Result<Option<Object>> {
        bucket::validate_key(key)?;
        let tx = self.connection.write()?;
        let bucket: Bucket = named::find_named(&tx, self.scope, target)?;
        let current = object(&tx, bucket.id, key)?;
        conditions.admit_write(current.as_ref())?;
        if current.is_some() {
            ledgers::check_unkept(&tx, &bucket, key)?;
            records::execute(&tx, DELETE_OBJECT, params![bucket.id, key])?;
            tx.commit()?;
        }
        Ok(current)
    }

    pub fn list_objects(
        &self,
        target: impl Into<Target<BucketId>>,
        query: &ListQuery,
    ) -> Result<Listing> {
        query.validate()?;
        let bucket = self.find_bucket(target)?;
        list(&self.connection, bucket.id, query)
    }

    // Every blob an object names, which each controller keeps.
    pub fn bucket_blobs(&self) -> Result<BTreeMap<(ProjectId, ContentDigest), u64>> {
        Ok(records::rows(&self.connection, BLOBS, [], |row| {
            Ok((
                (row.get::<_, ProjectId>(0)?, row.get::<_, ContentDigest>(1)?),
                row.get::<_, u64>(2)?,
            ))
        })?
        .into_iter()
        .collect())
    }

    // Whether an object of the bucket names the blob, so a reader of the bucket
    // may read it.
    pub fn bucket_has_blob(&self, bucket: BucketId, digest: &ContentDigest) -> Result<bool> {
        records::exists(&self.connection, BUCKET_HAS_BLOB, params![bucket, digest])
    }

    // Whether a version of one of the project's scripts binds the bucket, which
    // lets the project's script host use it.
    pub fn script_binds_bucket(&self, project: ProjectId, name: &Name) -> Result<bool> {
        records::exists(&self.connection, SCRIPT_BINDS, params![project, name])
    }
}

#[cfg(test)]
mod tests;
