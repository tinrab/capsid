mod intervals;
mod ledger;
pub(crate) mod prices;

use std::collections::BTreeMap;

use capsid_core::units::{HOUR_MS, MIB, MINUTE_MS};
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Instance, NodeId, ProjectId,
    checkpoint::{self, Checkpoint},
    cluster::Labels,
    ledger::LedgerStatus,
    price::{Cost, List, Money},
    project::{Budget, Measure},
    time::UnixMillis,
    usage::{
        Bucket, Export, Grouping, Item, MAX_EXPORT_HOURS, MILLI, Meter, Query, RETENTION_MS, Total,
        hour_of,
    },
    volume::{self, Volume, backup::Backup},
};
use rusqlite::{Connection, params};

pub(crate) use intervals::{forget_attempt, forget_worker, observe};
pub(crate) use ledger::{Ledger, Owner};

use crate::{
    controller::{
        ControllerStore, buckets::sizes as bucket_sizes, datasets, durables, images, ledgers,
    },
    scope::Scope,
};

// How often the leader adds to the buckets.
const SAMPLE_MS: u64 = MINUTE_MS;

const PERCENT: u128 = 100;

// The latest time SQLite stores.
const LATEST: UnixMillis = UnixMillis::from_ms(i64::MAX.unsigned_abs());

const SAMPLED_AT: &str = "SELECT sampled_at FROM usage_clock WHERE id = 1";

const PUT_SAMPLED_AT: &str = "
    INSERT INTO usage_clock (id, sampled_at) VALUES (1, ?1)
    ON CONFLICT(id) DO UPDATE SET sampled_at = excluded.sampled_at";

const DELETE_OLD_BUCKETS: &str = "DELETE FROM usage_buckets WHERE hour < ?1";

const REPORTED_SEQUENCE: &str = "SELECT sequence FROM meter_reports WHERE source = ?1";

const PUT_REPORT: &str = "
    INSERT INTO meter_reports (source, sequence, reported_at) VALUES (?1, ?2, ?3)
    ON CONFLICT(source) DO UPDATE
    SET sequence = excluded.sequence, reported_at = excluded.reported_at";

const DELETE_OLD_REPORTS: &str = "DELETE FROM meter_reports WHERE reported_at < ?1";

// Children draw from their parent's budget, which the parent is metered for.
const LIST_METERED_INSTANCES: &str = "
    SELECT record FROM instances
    WHERE state <> 'removed'
        AND creation_request NOT IN (SELECT l.request FROM workload_launches l
            JOIN guest_children g ON g.workload = l.workload)";

const LIST_VOLUMES: &str = "SELECT record FROM volumes";

const LIST_BACKUPS: &str = "SELECT record FROM volume_backups";

const LIST_CHECKPOINTS: &str = "SELECT record FROM checkpoints";

// A bucket keeps its project's ancestry, so the usage of a project that is gone
// still counts for the projects above it.
const LIST_BUCKETS: &str = "
    SELECT hour, used, project, ancestry, meter, gpu, owner, name, tags, milli
    FROM usage_buckets
    WHERE (?1 IS NULL OR ancestry GLOB ?1) AND hour >= ?2 AND hour < ?3
    ORDER BY hour, project, owner, meter, gpu, tags, used";

const USED_SINCE: &str = "
    SELECT COALESCE(SUM(milli), 0) FROM usage_buckets
    WHERE ancestry GLOB ?1 AND meter = ?2 AND (?3 IS NULL OR gpu = ?3) AND hour >= ?4";

const USED_SINCE_BY_ITEM: &str = "
    SELECT meter, gpu, used, SUM(milli) FROM usage_buckets
    WHERE ancestry GLOB ?1 AND hour >= ?2
    GROUP BY meter, gpu, used";

// What is stored, whether or not anything runs, with its size.
fn stored(connection: &Connection) -> Result<Vec<(Owner, Meter, u64)>> {
    let untagged = Labels::default();
    let mut stored = Vec::new();
    for instance in records::list::<Instance>(connection, LIST_METERED_INSTANCES, [])? {
        stored.push((
            Owner::of(connection, &instance)?,
            Meter::DiskMibSeconds,
            u64::from(instance.spec.resources.writable_mib),
        ));
    }

    for volume in records::list::<Volume>(connection, LIST_VOLUMES, [])? {
        if !matches!(volume.state, volume::State::Removed | volume::State::Lost) {
            let (id, name) = (volume.id, &volume.spec.name);
            stored.push((
                Owner::new(volume.project, "volume", id, name, &untagged),
                Meter::DiskMibSeconds,
                volume.spec.size_mib,
            ));
        }
    }

    for backup in records::list::<Backup>(connection, LIST_BACKUPS, [])? {
        let written_mib = backup.written_mib();
        let name = backup.name.unwrap_or_else(|| backup.id.to_string());
        stored.push((
            Owner::new(backup.project, "backup", backup.id, name, &untagged),
            Meter::SnapshotMibSeconds,
            written_mib,
        ));
    }

    for images::Stored {
        project,
        name,
        bytes,
    } in images::sizes(connection)?
    {
        let owner = match name {
            Some((id, name)) => Owner::new(project, "image", id, name, &untagged),
            None => Owner::new(project, "image-steps", project, "image steps", &untagged),
        };
        stored.push((owner, Meter::ImageMibSeconds, bytes.div_ceil(MIB)));
    }

    for (dataset, bytes) in datasets::sizes(connection)? {
        let name = dataset.name.to_string();
        stored.push((
            Owner::new(dataset.project, "dataset", dataset.id, name, &untagged),
            Meter::DatasetMibSeconds,
            bytes.div_ceil(MIB),
        ));
    }

    for (owner, bytes) in bucket_sizes(connection)? {
        if bytes > 0 {
            stored.push((owner, Meter::BucketMibSeconds, bytes.div_ceil(MIB)));
        }
    }

    for (class, bytes) in durables::class_sizes(connection)? {
        if bytes > 0 {
            stored.push((
                durables::owner(&class),
                Meter::DurableMibSeconds,
                bytes.div_ceil(MIB),
            ));
        }
    }

    for ledger in ledgers::in_scope(connection, Scope::All)? {
        let LedgerStatus {
            ledger,
            stored_bytes,
            ..
        } = ledgers::status(connection, ledger)?;
        if stored_bytes > 0 {
            stored.push((
                ledgers::owner(ledger.project, ledger.id, &ledger.name),
                Meter::LedgerMibSeconds,
                stored_bytes.div_ceil(MIB),
            ));
        }
    }

    for checkpoint in records::list::<Checkpoint>(connection, LIST_CHECKPOINTS, [])? {
        if !matches!(
            checkpoint.state,
            checkpoint::State::Deleted | checkpoint::State::Failed { .. }
        ) && let Some(manifest) = &checkpoint.manifest
        {
            let (project, id) = (checkpoint.project, checkpoint.id);
            let name = checkpoint.name.clone().unwrap_or_else(|| id.to_string());
            stored.push((
                Owner::new(project, "checkpoint", id, name, &untagged),
                Meter::SnapshotMibSeconds,
                checkpoint.places() * manifest.size_bytes().div_ceil(MIB),
            ));
        }
    }
    Ok(stored)
}

fn item(meter: &str, gpu: &str) -> Result<Item> {
    Ok(Item {
        meter: meter.parse()?,
        gpu: if gpu.is_empty() {
            None
        } else {
            Some(gpu.parse()?)
        },
    })
}

// A bucket as it is stored, with where its project is or was.
struct Row {
    ancestry: String,

    bucket: Bucket,
}

fn buckets(
    connection: &Connection,
    scope: Scope,
    from: UnixMillis,
    to: UnixMillis,
) -> Result<Vec<Row>> {
    let mut statement = connection.prepare_cached(LIST_BUCKETS)?;
    let mut rows = statement.query(params![scope.glob(), from, to])?;
    let mut buckets = Vec::new();
    while let Some(row) = rows.next()? {
        buckets.push(Row {
            ancestry: row.get(3)?,
            bucket: Bucket {
                hour: row.get(0)?,
                used: row.get(1)?,
                project: row.get(2)?,
                item: item(&row.get::<_, String>(4)?, &row.get::<_, String>(5)?)?,
                owner: row.get(6)?,
                name: row.get(7)?,
                tags: records::decode(&row.get::<_, String>(8)?)?,
                milli: row.get(9)?,
                cost: None,
            },
        });
    }
    Ok(buckets)
}

// The project in `ancestry` right below the scope's project, or a top-level one
// for every project; the scope's project stands for itself.
fn child_within(scope: Scope, ancestry: &str) -> Result<ProjectId> {
    let path: Vec<&str> = ancestry.split('/').filter(|id| !id.is_empty()).collect();
    let root = scope.project().map(|project| project.to_string());
    let below = path
        .iter()
        .position(|id| Some(*id) == root.as_deref())
        .map_or(0, |index| index + 1);
    path.get(below)
        .or_else(|| path.last())
        .and_then(|id| id.parse().ok())
        .ok_or_else(|| StoreError::corrupt("stored usage names no project"))
}

#[derive(Default)]
struct Sum {
    milli: u64,

    cost: Option<Cost>,
}

impl Sum {
    fn add(&mut self, bucket: &Bucket, prices: &List) {
        self.milli = self.milli.saturating_add(bucket.milli);
        if let Some(price) = prices.price(&bucket.item, bucket.used) {
            self.cost.get_or_insert_default().add(bucket.milli, price);
        }
    }
}

impl ControllerStore {
    // Adds what ran and what was stored since the last sample; returns whether
    // it was time to. `settled` says up to when each worker has reported what
    // its attempts held.
    pub fn sample_usage(
        &mut self,
        now: UnixMillis,
        settled: &BTreeMap<NodeId, UnixMillis>,
    ) -> Result<bool> {
        let due = |last: Option<UnixMillis>| last.is_none_or(|last| now >= last.after(SAMPLE_MS));
        if !due(sampled_at(&self.connection)?) {
            return Ok(false);
        }

        let tx = self.connection.write()?;
        let mut ledger = Ledger::open(&tx)?;
        intervals::advance(&tx, &mut ledger, settled)?;
        if let Some(last) = sampled_at(&tx)? {
            let span = (last.max(now.before(RETENTION_MS)), now);
            for (owner, meter, units) in stored(&tx)? {
                ledger.add_span(&owner, &meter.into(), units, span)?;
            }
        }

        ledger.write(&tx)?;
        records::execute(&tx, DELETE_OLD_BUCKETS, [hour_of(now.before(RETENTION_MS))])?;
        records::execute(&tx, PUT_SAMPLED_AT, [now])?;
        tx.commit()?;
        Ok(true)
    }

    // Totals in the scope's projects, at the prices that apply to the scope.
    pub fn usage_totals(&self, scope: Scope, query: &Query) -> Result<Vec<Total>> {
        if query.by == Grouping::Tag && query.tag.is_none() {
            return Err(StoreError::invalid("name the tag whose values to add up"));
        }

        let _snapshot = self.connection.snapshot()?;
        let from = query.from.map_or_else(UnixMillis::default, hour_of);
        let to = query.to.unwrap_or(LATEST).min(LATEST);
        let prices = prices::list(&self.connection, scope.project())?;
        let mut sums: BTreeMap<(ProjectId, Meter, Option<String>, Option<UnixMillis>), Sum> =
            BTreeMap::new();
        for Row { ancestry, bucket } in buckets(&self.connection, scope, from, to)? {
            let (project, name, hour) = match query.by {
                Grouping::Meter => (bucket.project, None, None),
                Grouping::Owner => (bucket.project, Some(bucket.name.clone()), None),
                Grouping::Function => match bucket.name.strip_prefix("function/") {
                    Some(name) => (bucket.project, Some(name.to_owned()), None),
                    None => continue,
                },
                Grouping::Gpu => match &bucket.item.gpu {
                    Some(kind) => (bucket.project, Some(kind.to_string()), None),
                    None => continue,
                },
                Grouping::Tag => {
                    let value = query.tag.as_deref().and_then(|key| bucket.tags.get(key));
                    (bucket.project, value.map(str::to_owned), None)
                }
                Grouping::Hour => (bucket.project, None, Some(bucket.hour)),
                Grouping::Child => (child_within(scope, &ancestry)?, None, None),
            };
            sums.entry((project, bucket.item.meter, name, hour))
                .or_default()
                .add(&bucket, &prices);
        }

        let mut paths = BTreeMap::new();
        if query.by == Grouping::Child {
            for (project, ..) in sums.keys() {
                // A project that is gone has only its ID left.
                let path = match self.find_project(*project) {
                    Ok(project) => project.path,
                    Err(error) if error.is_not_found() => project.to_string(),
                    Err(error) => return Err(error),
                };
                paths.insert(*project, path);
            }
        }
        Ok(sums
            .into_iter()
            .map(|((project, meter, name, hour), sum)| Total {
                project,
                meter,
                name: name.or_else(|| paths.get(&project).cloned()),
                hour,
                milli: sum.milli,
                cost: sum.cost.map(Cost::money),
            })
            .collect())
    }

    // Closed hours of the scope's projects after `after`, at most a day of them.
    pub fn export_usage(&self, scope: Scope, after: Option<UnixMillis>) -> Result<Export> {
        let tx = self.connection.snapshot()?;
        let closed_before = hour_of(sampled_at(&tx)?.unwrap_or_default());
        let from = after.map_or_else(UnixMillis::default, |after| hour_of(after).after(HOUR_MS));
        let first = buckets(&tx, scope, from, closed_before)?
            .first()
            .map(|row| row.bucket.hour);
        let Some(first) = first else {
            return Ok(Export {
                buckets: Vec::new(),
                closed_before,
                next: after,
            });
        };

        let to = first.after(MAX_EXPORT_HOURS * HOUR_MS).min(closed_before);
        let prices = prices::list(&tx, scope.project())?;
        let buckets: Vec<Bucket> = buckets(&tx, scope, first, to)?
            .into_iter()
            .map(|Row { mut bucket, .. }| {
                let mut sum = Sum::default();
                sum.add(&bucket, &prices);
                bucket.cost = sum.cost.map(Cost::money);
                bucket
            })
            .collect();
        let next = buckets.last().map(|bucket| bucket.hour).or(after);
        Ok(Export {
            buckets,
            closed_before,
            next,
        })
    }
}

// Whether a numbered report of a source is new. One that arrives twice, since
// its sender heard no answer, is counted once.
pub(crate) fn first(
    connection: &Connection,
    source: &str,
    sequence: u64,
    now: UnixMillis,
) -> Result<bool> {
    let last: Option<u64> = records::value(connection, REPORTED_SEQUENCE, [source])?;
    if last.is_some_and(|last| last >= sequence) {
        return Ok(false);
    }

    records::execute(connection, PUT_REPORT, params![source, sequence, now])?;
    records::execute(connection, DELETE_OLD_REPORTS, [now.before(RETENTION_MS)])?;
    Ok(true)
}

// When the leader last sampled; budgets count usage as of then.
pub(crate) fn sampled_at(connection: &Connection) -> Result<Option<UnixMillis>> {
    records::value(connection, SAMPLED_AT, [])
}

// What a project and everything below it used of a budget since `from`, in
// hundredths of the budget.
pub(crate) fn percent_used(
    connection: &Connection,
    project: ProjectId,
    budget: &Budget,
    from: UnixMillis,
) -> Result<u128> {
    let glob = Scope::Subtree(project).glob();
    let from = hour_of(from);
    let (used, amount) = match &budget.measure {
        Measure::Item(item) => {
            let gpu = item.gpu.as_ref().map(ToString::to_string);
            let params = params![glob, item.meter.as_str(), gpu, from];
            let used: Option<u64> = records::value(connection, USED_SINCE, params)?;
            (
                u128::from(used.unwrap_or_default()),
                u128::from(budget.amount) * u128::from(MILLI),
            )
        }
        Measure::Cost => {
            let prices = prices::list(connection, Some(project))?;
            let cost = cost_since(connection, &prices, glob, from)?;
            (cost.parts(), Money::whole(budget.amount).parts())
        }
    };
    Ok(used
        .saturating_mul(PERCENT)
        .checked_div(amount)
        .unwrap_or(PERCENT))
}

fn cost_since(
    connection: &Connection,
    prices: &List,
    glob: Option<String>,
    from: UnixMillis,
) -> Result<Money> {
    let mut cost = Cost::default();
    let rows = records::rows(connection, USED_SINCE_BY_ITEM, params![glob, from], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, UnixMillis>(2)?,
            row.get::<_, u64>(3)?,
        ))
    })?;
    for (meter, gpu, used, milli) in rows {
        if let Some(price) = prices.price(&item(&meter, &gpu)?, used) {
            cost.add(milli, price);
        }
    }
    Ok(cost.money())
}

#[cfg(test)]
mod tests;
