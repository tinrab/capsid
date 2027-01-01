use std::collections::BTreeMap;

use capsid_core::named_enum;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    Instance, ProjectId,
    ledger::LedgerStatus,
    metrics::Times,
    time::UnixMillis,
    usage::{Item, Meter},
    volume,
};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};

use crate::{
    controller::{
        ControllerStore, buckets, durables, edge, functions, instances, ledgers, projects, volumes,
    },
    scope::{Scope, in_scope},
};

const ADD_TO_COUNTER: &str = "
    INSERT INTO counters (project, counter, object, label, value) VALUES (?1, ?2, ?3, ?4, ?5)
    ON CONFLICT(project, counter, object, label) DO UPDATE SET value = value + excluded.value";

const LIST_COUNTERS: &str = concat!(
    "SELECT project, counter, object, label, value FROM counters WHERE (",
    in_scope!("?1"),
    ")"
);

const DELETE_COUNTERS: &str = "DELETE FROM counters WHERE object = ?1";

const LIST_OLDEST_CALLS: &str = "
    SELECT function, MIN(json_extract(record, '$.submitted_at')) FROM function_calls
    WHERE state = 'queued' GROUP BY function";

const SUM: &str = "sum";

// What is counted for as long as its project exists. A rate needs numbers that
// never fall, and usage goes after a while.
named_enum! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    pub(crate) enum Counter {
        Usage = "usage",
        Calls = "calls",
        CallTimes = "call_times",
        SetupTimes = "setup_times",
        Answers = "answers",
        AnswerTimes = "answer_times",
        // Of a durable class, by shard.
        DurableRequests = "durable_requests",
        DurableCommits = "durable_commits",
        DurableResets = "durable_resets",
        DurableAlarms = "durable_alarms",
        DurableFailedAlarms = "durable_failed_alarms",
        // Of a durable class as a whole.
        DurableCommitTimes = "durable_commit_times",
        // Of a ledger.
        LedgerAppends = "ledger_appends",
        LedgerAppendBytes = "ledger_append_bytes",
    }
}

// One object's share of a counter. Usage belongs to the project as a whole.
pub(crate) struct Counted<'a> {
    pub connection: &'a Connection,

    pub project: ProjectId,

    pub object: String,
}

impl Counted<'_> {
    pub(crate) fn add(&self, counter: Counter, label: &str, value: u64) -> Result<()> {
        if value > 0 {
            records::execute(
                self.connection,
                ADD_TO_COUNTER,
                params![self.project, counter.as_str(), self.object, label, value],
            )?;
        }
        Ok(())
    }

    pub(crate) fn add_times(&self, counter: Counter, times: &Times) -> Result<()> {
        self.add(counter, SUM, times.sum_ms)?;
        for (bucket, count) in times.counts.iter().enumerate() {
            self.add(counter, &bucket.to_string(), *count)?;
        }
        Ok(())
    }
}

pub(crate) fn forget(connection: &Connection, object: &str) -> Result<()> {
    records::execute(connection, DELETE_COUNTERS, [object])?;
    Ok(())
}

pub(crate) fn usage_label(item: &Item) -> String {
    match &item.gpu {
        Some(kind) => format!("{}/{kind}", item.meter),
        None => item.meter.to_string(),
    }
}

// Projects have their paths: two nested ones may share a name.
#[derive(Debug, Default)]
pub struct Measures {
    pub projects: Vec<ProjectMeasures>,

    pub functions: Vec<FunctionMeasures>,

    pub routes: Vec<RouteMeasures>,

    pub durables: Vec<DurableMeasures>,

    pub ledgers: Vec<LedgerMeasures>,

    pub volumes: Vec<VolumeMeasures>,
}

#[derive(Debug, Default)]
pub struct ProjectMeasures {
    pub project: String,

    pub suspended: bool,

    // By state.
    pub instances: BTreeMap<&'static str, u64>,

    // Held now, by kind.
    pub gpus: BTreeMap<String, u64>,

    // Objects of its buckets whose bytes no live worker holds.
    pub unreadable_objects: u64,

    // Thousandths since the project began.
    pub usage: Vec<(Meter, Option<String>, u64)>,
}

#[derive(Debug, Default)]
pub struct FunctionMeasures {
    pub project: String,

    pub name: String,

    pub queued: u64,

    pub running: u64,

    pub oldest_queued: Option<UnixMillis>,

    // By state.
    pub sandboxes: BTreeMap<&'static str, u64>,

    // By how they ended.
    pub calls: BTreeMap<String, u64>,

    pub call_times: Times,

    pub setup_times: Times,
}

#[derive(Debug, Default)]
pub struct RouteMeasures {
    pub project: String,

    pub name: String,

    // By status.
    pub answers: BTreeMap<String, u64>,

    pub times: Times,
}

// One durable class with storage: what its objects did, by shard, and how
// long its commits took.
#[derive(Debug, Default)]
pub struct DurableMeasures {
    pub project: String,

    pub name: String,

    pub shards: Vec<ShardMeasures>,

    pub commit_times: Times,
}

// One ledger: what was appended to it, and what its shards add up to as their
// sequencers last reported.
#[derive(Debug, Default)]
pub struct LedgerMeasures {
    pub project: String,

    pub name: String,

    pub shards: u32,

    pub appends: u64,

    pub append_bytes: u64,

    pub stored_bytes: u64,
}

#[derive(Debug)]
pub struct VolumeMeasures {
    pub project: String,

    pub name: String,

    pub size_mib: u64,

    // None until a sandbox that mounts it has said.
    pub usage: Option<volume::Usage>,

    pub last_backup_at: Option<UnixMillis>,
}

#[derive(Debug, Default)]
pub struct ShardMeasures {
    pub index: u16,

    pub generation: u64,

    pub requests: u64,

    pub commits: u64,

    pub resets: u64,

    pub alarms: u64,

    pub failed_alarms: u64,

    pub stored_bytes: u64,

    pub sockets: u64,
}

type Counters = BTreeMap<(ProjectId, String), BTreeMap<(Counter, String), u64>>;

fn counters(connection: &Connection, scope: Scope) -> Result<Counters> {
    let rows = records::rows(connection, LIST_COUNTERS, [scope.glob()], |row| {
        Ok((
            (row.get(0)?, row.get(2)?),
            row.get::<_, String>(1)?,
            row.get(3)?,
            row.get(4)?,
        ))
    })?;
    let mut counters = Counters::new();
    for (owner, counter, label, value) in rows {
        counters
            .entry(owner)
            .or_default()
            .insert((counter.parse()?, label), value);
    }
    Ok(counters)
}

fn labelled(
    counted: &BTreeMap<(Counter, String), u64>,
    wanted: Counter,
) -> impl Iterator<Item = (&str, u64)> {
    counted
        .iter()
        .filter(move |((counter, _), _)| *counter == wanted)
        .map(|((_, label), value)| (label.as_str(), *value))
}

fn times(counted: &BTreeMap<(Counter, String), u64>, wanted: Counter) -> Result<Times> {
    let mut times = Times::default();
    for (label, value) in labelled(counted, wanted) {
        if label == SUM {
            times.sum_ms = value;
            continue;
        }

        let bucket = label
            .parse()
            .ok()
            .and_then(|bucket: usize| times.counts.get_mut(bucket))
            .ok_or_else(|| StoreError::corrupt("a stored time has no bucket"))?;
        *bucket = value;
    }
    Ok(times)
}

fn instances_of(measures: &mut ProjectMeasures, instance: &Instance) {
    *measures
        .instances
        .entry(instance.observed.kind().as_str())
        .or_default() += 1;
    if let Some(kind) = &instance.gpu_kind {
        let held = projects::usage::held_gpus(instance);
        if held > 0 {
            *measures.gpus.entry(kind.to_string()).or_default() += held;
        }
    }
}

impl ControllerStore {
    pub fn measures(&self, scope: Scope) -> Result<Measures> {
        let tx = self.connection.snapshot()?;
        let counters = counters(&tx, scope)?;
        let nothing = BTreeMap::new();
        let counted = |project: ProjectId, object: String| {
            counters.get(&(project, object)).unwrap_or(&nothing)
        };

        let mut by_project = BTreeMap::new();
        for project in projects::in_scope(&tx, scope)? {
            let mut usage = Vec::new();
            for (label, milli) in labelled(counted(project.id, String::new()), Counter::Usage) {
                let (meter, gpu) = match label.split_once('/') {
                    Some((meter, gpu)) => (meter, Some(gpu.to_owned())),
                    None => (label, None),
                };
                usage.push((meter.parse()?, gpu, milli));
            }

            by_project.insert(
                project.id,
                ProjectMeasures {
                    project: project.path,
                    suspended: project.suspension.is_some(),
                    usage,
                    ..ProjectMeasures::default()
                },
            );
        }

        for instance in instances::list_live(&tx, scope)? {
            if let Some(measures) = by_project.get_mut(&instance.project) {
                instances_of(measures, &instance);
            }
        }

        for (project, objects) in buckets::unreadable(&tx)? {
            if let Some(measures) = by_project.get_mut(&project) {
                measures.unreadable_objects = objects;
            }
        }

        let path = |project: ProjectId| {
            by_project
                .get(&project)
                .map_or_else(|| project.to_string(), |measures| measures.project.clone())
        };
        let oldest: BTreeMap<String, UnixMillis> =
            records::rows(&tx, LIST_OLDEST_CALLS, [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })?
            .into_iter()
            .collect();
        let mut called = Vec::new();
        for function in functions::in_scope(&tx, scope)? {
            let id = function.id.to_string();
            let counts = functions::counts(&tx, function.id)?;
            let mut sandboxes = BTreeMap::new();
            for runner in functions::runners(&tx, function.id)? {
                if runner.live() {
                    *sandboxes.entry(runner.state.as_str()).or_default() += 1;
                }
            }

            let counted = counted(function.project, id.clone());
            called.push(FunctionMeasures {
                project: path(function.project),
                name: function.name.to_string(),
                queued: counts.queued,
                running: counts.running,
                oldest_queued: oldest.get(&id).copied(),
                sandboxes,
                calls: labelled(counted, Counter::Calls)
                    .map(|(label, value)| (label.to_owned(), value))
                    .collect(),
                call_times: times(counted, Counter::CallTimes)?,
                setup_times: times(counted, Counter::SetupTimes)?,
            });
        }

        let mut routes = Vec::new();
        for route in edge::routes_in(&tx, scope)? {
            let counted = counted(route.project, route.id.to_string());
            routes.push(RouteMeasures {
                project: path(route.project),
                name: route.name.to_string(),
                answers: labelled(counted, Counter::Answers)
                    .map(|(label, value)| (label.to_owned(), value))
                    .collect(),
                times: times(counted, Counter::AnswerTimes)?,
            });
        }

        let mut stored = Vec::new();
        for (class, shards) in durables::measured(&tx, scope)? {
            let counted = counted(class.project, class.id.to_string());
            let count = |counter: Counter, index: u16| {
                counted
                    .get(&(counter, index.to_string()))
                    .copied()
                    .unwrap_or_default()
            };
            stored.push(DurableMeasures {
                project: path(class.project),
                name: class.spec.name.to_string(),
                shards: shards
                    .iter()
                    .map(|shard| ShardMeasures {
                        index: shard.index,
                        generation: shard.generation,
                        requests: count(Counter::DurableRequests, shard.index),
                        commits: count(Counter::DurableCommits, shard.index),
                        resets: count(Counter::DurableResets, shard.index),
                        alarms: count(Counter::DurableAlarms, shard.index),
                        failed_alarms: count(Counter::DurableFailedAlarms, shard.index),
                        stored_bytes: shard.stored_bytes,
                        sockets: shard.sockets,
                    })
                    .collect(),
                commit_times: times(counted, Counter::DurableCommitTimes)?,
            });
        }

        let mut kept = Vec::new();
        for ledger in ledgers::in_scope(&tx, scope)? {
            let LedgerStatus {
                ledger,
                shards,
                stored_bytes,
                ..
            } = ledgers::status(&tx, ledger)?;
            let counted = counted(ledger.project, ledger.id.to_string());
            let count = |counter: Counter| {
                counted
                    .get(&(counter, String::new()))
                    .copied()
                    .unwrap_or_default()
            };
            kept.push(LedgerMeasures {
                project: path(ledger.project),
                name: ledger.name.to_string(),
                shards,
                appends: count(Counter::LedgerAppends),
                append_bytes: count(Counter::LedgerAppendBytes),
                stored_bytes,
            });
        }

        let mut volumes = Vec::new();
        let backed_up = volumes::backups::newest(&tx)?;
        for volume in volumes::in_scope(&tx, scope)? {
            volumes.push(VolumeMeasures {
                project: path(volume.project),
                name: volume.spec.name.to_string(),
                size_mib: volume.spec.size_mib,
                usage: self.volume_usage(&volume),
                last_backup_at: backed_up.get(&volume.id).copied(),
            });
        }
        Ok(Measures {
            volumes,
            functions: called,
            routes,
            durables: stored,
            ledgers: kept,
            projects: by_project.into_values().collect(),
        })
    }
}
