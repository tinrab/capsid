use std::collections::BTreeMap;

use capsid_database::{Result, records};
use capsid_model::{
    Instance, MIB, ObservedState, ProjectId,
    checkpoint::{self, Checkpoint},
    template::{self, Template},
    time::UnixMillis,
    usage::{
        Bucket, Export, Grouping, HOUR_MS, MAX_EXPORT_HOURS, Meter, Query, RETENTION_MS, Total,
        hour_of,
    },
    volume::{self, Volume, backup::Backup},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{ControllerStore, projects::quota},
    scope::Scope,
};

// How often the leader adds to the buckets.
const SAMPLE_MS: u64 = 60 * 1000;

// A controller that was down longer than this bills the gap only up to it:
// what ran while no controller watched is not known.
const MAX_GAP_MS: u64 = 10 * 60 * 1000;

// The latest time SQLite stores.
const LATEST: UnixMillis = UnixMillis::from_ms(i64::MAX.unsigned_abs());

const CLOCK: &str = "SELECT sampled_at FROM usage_clock WHERE id = 1";

const SET_CLOCK: &str = "
    INSERT INTO usage_clock (id, sampled_at) VALUES (1, ?1)
    ON CONFLICT(id) DO UPDATE SET sampled_at = excluded.sampled_at";

const ADD: &str = "
    INSERT INTO usage_buckets (hour, project, meter, resource, name, milli)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6)
    ON CONFLICT(hour, project, meter, resource)
    DO UPDATE SET milli = milli + excluded.milli, name = excluded.name";

const PRUNE: &str = "DELETE FROM usage_buckets WHERE hour < ?1";

// Children draw from their parent's budget, which the parent is metered for.
const INSTANCES: &str = "
    SELECT record FROM instances
    WHERE state <> 'removed'
        AND creation_request NOT IN (SELECT l.request FROM workload_launches l
            JOIN guest_children g ON g.workload = l.workload)";

const VOLUMES: &str = "SELECT record FROM volumes";

const BACKUPS: &str = "SELECT record FROM volume_backups";

const CHECKPOINTS: &str = "SELECT record FROM checkpoints";

const TEMPLATES: &str = "SELECT record FROM templates";

const BUCKETS: &str = "
    SELECT hour, project, meter, resource, name, milli FROM usage_buckets
    WHERE (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
        AND hour >= ?2 AND hour < ?3
    ORDER BY hour, project, meter, resource";

const SINCE: &str = "
    SELECT COALESCE(SUM(milli), 0) FROM usage_buckets
    WHERE (?1 IS NULL OR project IN (SELECT id FROM projects WHERE ancestry GLOB ?1))
        AND meter = ?2 AND hour >= ?3";

// What one resource holds of one meter while the sample lasts.
struct Reading {
    project: ProjectId,

    meter: Meter,

    resource: String,

    name: String,

    units: u64,
}

fn read(
    readings: &mut Vec<Reading>,
    project: ProjectId,
    resource: (&str, String, String),
    held: &[(Meter, u64)],
) {
    let (kind, id, name) = resource;
    for &(meter, units) in held {
        if units > 0 {
            readings.push(Reading {
                project,
                meter,
                resource: format!("{kind}/{id}"),
                name: format!("{kind}/{name}"),
                units,
            });
        }
    }
}

fn measure(connection: &Connection) -> Result<Vec<Reading>> {
    let mut readings = Vec::new();
    for instance in records::list::<Instance>(connection, INSTANCES, [])? {
        let mut held = vec![(
            Meter::DiskMibSeconds,
            u64::from(instance.spec.resources.writable_mib),
        )];
        if matches!(instance.observed, ObservedState::Running { .. }) {
            let running = quota::running(&instance.spec);
            held.extend([
                (Meter::VcpuSeconds, running.vcpus),
                (Meter::MemoryMibSeconds, running.memory_mib),
                (Meter::GpuSeconds, running.gpus),
                (Meter::InstanceSeconds, 1),
            ]);
        }

        let resource = (
            "instance",
            instance.id.to_string(),
            instance.spec.name.to_string(),
        );
        read(&mut readings, instance.project, resource, &held);
    }

    for volume in records::list::<Volume>(connection, VOLUMES, [])? {
        if !matches!(volume.state, volume::State::Removed | volume::State::Lost) {
            let resource = (
                "volume",
                volume.id.to_string(),
                volume.spec.name.to_string(),
            );
            let held = [(Meter::DiskMibSeconds, volume.spec.size_mib)];
            read(&mut readings, volume.project, resource, &held);
        }
    }

    for backup in records::list::<Backup>(connection, BACKUPS, [])? {
        let id = backup.id.to_string();
        let name = backup.name.clone().unwrap_or_else(|| id.clone());
        let held = [(Meter::SnapshotMibSeconds, backup.spec.size_mib)];
        read(&mut readings, backup.project, ("backup", id, name), &held);
    }

    for checkpoint in records::list::<Checkpoint>(connection, CHECKPOINTS, [])? {
        if !matches!(
            checkpoint.state,
            checkpoint::State::Deleted | checkpoint::State::Failed { .. }
        ) && let Some(manifest) = &checkpoint.manifest
        {
            let id = checkpoint.id.to_string();
            let name = checkpoint.name.clone().unwrap_or_else(|| id.clone());
            let held = [(
                Meter::SnapshotMibSeconds,
                manifest.stored_bytes().div_ceil(MIB),
            )];
            read(
                &mut readings,
                checkpoint.project,
                ("checkpoint", id, name),
                &held,
            );
        }
    }

    for template in records::list::<Template>(connection, TEMPLATES, [])? {
        if !matches!(
            template.state,
            template::State::Deleted | template::State::Failed { .. }
        ) && let Some(manifest) = &template.manifest
        {
            let id = template.id.to_string();
            let name = template.name.clone().unwrap_or_else(|| id.clone());
            let held = [(
                Meter::SnapshotMibSeconds,
                manifest.private_disk.size_bytes.div_ceil(MIB),
            )];
            read(
                &mut readings,
                template.project,
                ("template", id, name),
                &held,
            );
        }
    }
    Ok(readings)
}

// The span from `from` to `to`, split where hours begin.
fn hours(from: u64, to: u64) -> Vec<(u64, u64)> {
    let mut spans = Vec::new();
    let mut start = from;
    while start < to {
        let end = (start - start % HOUR_MS + HOUR_MS).min(to);
        spans.push((start, end));
        start = end;
    }
    spans
}

fn buckets(
    connection: &Connection,
    scope: Scope,
    from: UnixMillis,
    to: UnixMillis,
) -> Result<Vec<Bucket>> {
    let mut statement = connection.prepare_cached(BUCKETS)?;
    let rows = statement
        .query_map(params![scope.glob(), from, to], |row| {
            Ok((
                row.get::<_, UnixMillis>(0)?,
                row.get::<_, ProjectId>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    rows.into_iter()
        .map(|(hour, project, meter, resource, name, milli)| {
            Ok(Bucket {
                hour,
                project,
                meter: meter.parse()?,
                resource,
                name,
                milli: records::unsigned(milli)?,
            })
        })
        .collect()
}

impl ControllerStore {
    // Adds what ran and what was stored since the last sample, split where
    // hours begin; returns whether it sampled.
    pub fn sample_usage(&mut self, now: UnixMillis) -> Result<bool> {
        let tx = self.connection.write()?;
        let last = sampled_at(&tx)?;
        if last.is_some_and(|last| now < last.after(SAMPLE_MS)) {
            return Ok(false);
        }

        if let Some(last) = last {
            let from = last.as_ms().max(now.as_ms().saturating_sub(MAX_GAP_MS));
            let readings = measure(&tx)?;
            let mut add = tx.prepare_cached(ADD)?;
            for (start, end) in hours(from, now.as_ms()) {
                let hour = hour_of(UnixMillis::from_ms(start));
                for reading in &readings {
                    add.execute(params![
                        hour,
                        reading.project,
                        reading.meter.as_str(),
                        reading.resource,
                        reading.name,
                        records::signed(reading.units.saturating_mul(end - start))?
                    ])?;
                }
            }
        }

        let expired = UnixMillis::from_ms(now.as_ms().saturating_sub(RETENTION_MS));
        tx.prepare_cached(PRUNE)?.execute([hour_of(expired)])?;
        tx.prepare_cached(SET_CLOCK)?.execute([now])?;
        tx.commit()?;
        Ok(true)
    }

    // Totals in the scope's projects.
    pub fn usage_totals(&self, scope: Scope, query: &Query) -> Result<Vec<Total>> {
        let from = query.from.map_or_else(UnixMillis::default, hour_of);
        let to = query.to.unwrap_or(LATEST).min(LATEST);
        let mut totals: BTreeMap<(ProjectId, Meter, Option<String>, Option<UnixMillis>), u64> =
            BTreeMap::new();
        let mut children: BTreeMap<ProjectId, (ProjectId, String)> = BTreeMap::new();
        for bucket in buckets(&self.connection, scope, from, to)? {
            let (project, name, hour) = match query.by {
                Grouping::Meter => (bucket.project, None, None),
                Grouping::Resource => (bucket.project, Some(bucket.name), None),
                Grouping::Hour => (bucket.project, None, Some(bucket.hour)),
                Grouping::Child => {
                    let (child, path) = match children.get(&bucket.project) {
                        Some(found) => found.clone(),
                        None => {
                            let child = self.child_within(scope, bucket.project)?;
                            let found = (child, self.find_project(child)?.path);
                            children.insert(bucket.project, found.clone());
                            found
                        }
                    };
                    (child, Some(path), None)
                }
            };
            let total = totals
                .entry((project, bucket.meter, name, hour))
                .or_default();
            *total = total.saturating_add(bucket.milli);
        }
        Ok(totals
            .into_iter()
            .map(|((project, meter, name, hour), milli)| Total {
                project,
                meter,
                name,
                hour,
                milli,
            })
            .collect())
    }

    // Closed hours after `after`, at most a day of them.
    pub fn export_usage(&self, after: Option<UnixMillis>) -> Result<Export> {
        let closed_before = hour_of(sampled_at(&self.connection)?.unwrap_or_default());
        let from = after.map_or_else(UnixMillis::default, |after| hour_of(after).after(HOUR_MS));
        let first = buckets(&self.connection, Scope::All, from, closed_before)?
            .first()
            .map(|bucket| bucket.hour);
        let Some(first) = first else {
            return Ok(Export {
                buckets: Vec::new(),
                closed_before,
                next: after,
            });
        };

        let to = first.after(MAX_EXPORT_HOURS * HOUR_MS).min(closed_before);
        let buckets = buckets(&self.connection, Scope::All, first, to)?;
        let next = buckets.last().map(|bucket| bucket.hour).or(after);
        Ok(Export {
            buckets,
            closed_before,
            next,
        })
    }
}

// Adds `milli` of `meter` to a resource's bucket for `hour`, for meters that
// a reporter measures instead of the sampler.
pub(crate) fn add(
    connection: &Connection,
    hour: UnixMillis,
    project: ProjectId,
    meter: Meter,
    resource: &str,
    name: &str,
    milli: u64,
) -> Result<()> {
    connection.prepare_cached(ADD)?.execute(params![
        hour,
        project,
        meter.as_str(),
        resource,
        name,
        records::signed(milli)?
    ])?;
    Ok(())
}

// When the leader last sampled; budgets count usage as of then.
pub(crate) fn sampled_at(connection: &Connection) -> Result<Option<UnixMillis>> {
    records::value(connection, CLOCK, [])
}

// A project's use of one meter since `from`, in thousandths.
pub(crate) fn metered_since(
    connection: &Connection,
    scope: Scope,
    meter: Meter,
    from: UnixMillis,
) -> Result<u64> {
    let milli: Option<i64> = records::value(
        connection,
        SINCE,
        params![scope.glob(), meter.as_str(), hour_of(from)],
    )?;
    records::unsigned(milli.unwrap_or_default())
}

#[cfg(test)]
mod tests;
