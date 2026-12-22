use std::collections::BTreeMap;

use capsid_core::units::HOUR_MS;
use capsid_database::{Result, records};
use capsid_model::{
    Instance, ProjectId,
    cluster::Labels,
    time::UnixMillis,
    usage::{Item, hour_of},
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use super::sampled_at;
use crate::controller::{
    functions,
    measures::{self, Counted, Counter},
    pools, projects, workloads,
};

const ADD_TO_BUCKET: &str = "
    INSERT INTO usage_buckets
        (hour, used, project, ancestry, meter, gpu, owner, name, tags, milli)
    VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
    ON CONFLICT(hour, project, owner, meter, gpu, tags, used)
    DO UPDATE SET milli = milli + excluded.milli, name = excluded.name";

// Who uses something: the function, service, job, or pool that an instance
// belongs to, or the record itself.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Owner {
    pub project: ProjectId,

    pub id: String,

    pub name: String,

    pub tags: Labels,
}

impl Owner {
    pub(crate) fn new(
        project: ProjectId,
        kind: &str,
        id: impl ToString,
        name: impl ToString,
        tags: &Labels,
    ) -> Self {
        Self {
            project,
            id: format!("{kind}/{}", id.to_string()),
            name: format!("{kind}/{}", name.to_string()),
            tags: tags.clone(),
        }
    }

    pub(crate) fn of(connection: &Connection, instance: &Instance) -> Result<Self> {
        let (project, tags) = (instance.project, &instance.spec.tags);
        let id = instance.id;
        if let Some(runner) = functions::owning_runner(connection, id)? {
            let name = functions::name(connection, runner.function)?;
            return Ok(Self::new(project, "function", runner.function, name, tags));
        }

        if let Some(workload) = workloads::get_owner(connection, id)? {
            let kind = if workload.system {
                "system"
            } else if workload.job.is_some() || workload.schedule.is_some() {
                "job"
            } else {
                "service"
            };
            return Ok(Self::new(project, kind, workload.id, workload.name, tags));
        }

        if let Some(member) = pools::get_owning_member(connection, id)? {
            let name = pools::name(connection, member.pool)?;
            return Ok(Self::new(project, "pool", member.pool, name, tags));
        }
        Ok(Self::new(
            project,
            "instance",
            id,
            &instance.spec.name,
            tags,
        ))
    }
}

// Sorted, so that equal buckets add up before they are written.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    hour: UnixMillis,

    used: UnixMillis,

    project: ProjectId,

    owner: String,

    item: Item,

    tags: String,
}

struct Amount {
    name: String,

    milli: u64,
}

// Amounts on their way into the buckets. What was used in an hour that is
// closed goes into the hour that is open, so an exported hour never changes.
pub(crate) struct Ledger {
    open: UnixMillis,

    amounts: BTreeMap<Key, Amount>,
}

impl Ledger {
    pub(crate) fn open(connection: &Connection) -> Result<Self> {
        Ok(Self {
            open: hour_of(sampled_at(connection)?.unwrap_or_default()),
            amounts: BTreeMap::new(),
        })
    }

    pub(crate) fn add(
        &mut self,
        owner: &Owner,
        item: Item,
        at: UnixMillis,
        milli: u64,
    ) -> Result<()> {
        if milli == 0 {
            return Ok(());
        }

        let used = hour_of(at);
        let key = Key {
            hour: used.max(self.open),
            used,
            project: owner.project,
            owner: owner.id.clone(),
            item,
            tags: records::encode(&owner.tags)?,
        };
        let amount = self.amounts.entry(key).or_insert_with(|| Amount {
            name: String::new(),
            milli: 0,
        });
        amount.name.clone_from(&owner.name);
        amount.milli = amount.milli.saturating_add(milli);
        Ok(())
    }

    // Adds `units` of the item for each second from `from` to `to`.
    pub(crate) fn add_span(
        &mut self,
        owner: &Owner,
        item: &Item,
        units: u64,
        (from, to): (UnixMillis, UnixMillis),
    ) -> Result<()> {
        for (start, end) in hours(from.as_ms(), to.as_ms()) {
            let at = UnixMillis::from_ms(start);
            self.add(owner, item.clone(), at, units.saturating_mul(end - start))?;
        }
        Ok(())
    }

    pub(crate) fn write(self, connection: &Connection) -> Result<()> {
        // A purged project is metered until its records are gone; its buckets
        // keep where it was, so that the projects above still count them.
        let mut ancestries = BTreeMap::new();
        for (key, amount) in self.amounts {
            let ancestry = if let Some(ancestry) = ancestries.get(&key.project) {
                ancestry
            } else {
                let ancestry = projects::ancestry(connection, key.project)?;
                ancestries.entry(key.project).or_insert(ancestry)
            };
            Counted {
                connection,
                project: key.project,
                object: String::new(),
            }
            .add(
                Counter::Usage,
                &measures::usage_label(&key.item),
                amount.milli,
            )?;
            let gpu = key.item.gpu.map(|kind| kind.to_string());
            records::execute(
                connection,
                ADD_TO_BUCKET,
                params![
                    key.hour,
                    key.used,
                    key.project,
                    ancestry,
                    key.item.meter.as_str(),
                    gpu.unwrap_or_default(),
                    key.owner,
                    amount.name,
                    key.tags,
                    amount.milli
                ],
            )?;
        }
        Ok(())
    }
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
