use std::collections::{BTreeMap, BTreeSet};

use capsid_core::units::MIB;
use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ChildBudget, DesiredState, Instance, InstanceId, InstanceSpec, Launch, ObservedState,
    ProjectId, RequestId, Resources, Runtime, StopsFor,
    checkpoint::Checkpoint,
    gpu::Kind,
    profile::Terms,
    project::{Limit, Measure, Overrun, Project, Shortfall, Usage, queue_refusal},
    time::UnixMillis,
    volume::{self, Volume},
};
use rusqlite::Connection;

use crate::{
    controller::{
        metering,
        projects::{
            path_to, terms, terms_for,
            usage::{count, usage_except},
        },
    },
    scope::Scope,
};

// The percentage at which a budget is used up.
const FULL: u128 = 100;

const IS_CHILD: &str = "
    SELECT EXISTS(SELECT 1 FROM workload_launches l
        JOIN guest_children g ON g.workload = l.workload
        WHERE l.request = ?1)";

const IS_CHILD_INSTANCE: &str = "
    SELECT EXISTS(SELECT 1 FROM instances i
        JOIN workload_launches l ON l.request = i.creation_request
        JOIN guest_children g ON g.workload = l.workload
        WHERE i.id = ?1)";

fn compute(resources: &Resources, children: Option<&ChildBudget>) -> Usage {
    let (vcpus, memory_mib) = children.map_or((0, 0), |budget| (budget.vcpus, budget.memory_mib));
    Usage::from([
        (Limit::Vcpus, u64::from(resources.vcpus) + u64::from(vcpus)),
        (
            Limit::MemoryMib,
            u64::from(resources.memory_mib) + u64::from(memory_mib),
        ),
        (Limit::Gpus, u64::from(resources.gpu_count())),
    ])
}

fn created(resources: &Resources, children: Option<&ChildBudget>) -> Usage {
    let mut usage = compute(resources, children);
    usage.set(Limit::Instances, 1);
    usage.set(Limit::DiskMib, u64::from(resources.writable_mib));
    usage
}

// The compute an instance holds while it runs, including its children's budget.
pub(crate) fn running(spec: &InstanceSpec) -> Usage {
    compute(&spec.resources, spec.children.as_ref())
}

// What a new instance takes: a slot, its writable disk, and its compute,
// since a new instance is desired running.
pub(crate) fn instance(spec: &InstanceSpec) -> Usage {
    created(&spec.resources, spec.children.as_ref())
}

// What `count` more replicas of a workload template take.
pub(crate) fn replicas(launch: &Launch, count: u16) -> Usage {
    let one = created(&launch.resources, launch.children.as_ref());
    let mut total = Usage::default();
    for _ in 0..count {
        total.add(&one);
    }
    total
}

// A checkpoint before its capture finishes: at most the guest's memory, its
// writable disk, and copies of `volumes`.
pub(crate) fn capture_estimate(spec: &InstanceSpec, volumes: &[volume::Spec]) -> Usage {
    let guest = u64::from(spec.resources.memory_mib) + u64::from(spec.resources.writable_mib);
    let snapshot_mib = volumes
        .iter()
        .fold(guest, |total, volume| total.saturating_add(volume.size_mib));
    Usage::from([(Limit::SnapshotMib, snapshot_mib)])
}

// A save before its capture finishes, with the copy on a second worker.
pub(crate) fn save_estimate(spec: &InstanceSpec, volumes: &[volume::Spec]) -> Usage {
    let mut usage = capture_estimate(spec, volumes);
    usage.raise(Limit::SnapshotMib, usage.get(Limit::SnapshotMib));
    usage
}

// Copies on a second worker of the checkpoint that a sandbox sleeps in and of
// its volumes.
pub(crate) fn standby(record: &Checkpoint, volumes: &[Volume]) -> Usage {
    let snapshot_mib = record
        .manifest
        .as_ref()
        .map_or(0, |manifest| manifest.size_bytes().div_ceil(MIB));
    let disk_mib = volumes.iter().map(|volume| volume.spec.size_mib).sum();
    Usage::from([
        (Limit::SnapshotMib, snapshot_mib),
        (Limit::DiskMib, disk_mib),
    ])
}

// What an instance still holds once it stopped: a container keeps its GPUs until
// it is removed.
pub(crate) fn kept(spec: &InstanceSpec) -> Usage {
    let gpus = match spec.runtime {
        Runtime::Docker => u64::from(spec.resources.gpu_count()),
        Runtime::Firecracker | Runtime::Gvisor | Runtime::Host => 0,
    };
    Usage::from([(Limit::Gpus, gpus)])
}

// What a stopped instance takes when it starts.
pub(crate) fn started(spec: &InstanceSpec) -> Usage {
    let mut usage = running(spec);
    usage.set(
        Limit::Gpus,
        usage.get(Limit::Gpus) - kept(spec).get(Limit::Gpus),
    );
    usage
}

pub(crate) fn counts_running(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running
        || instance.stops_for == Some(StopsFor::Restore)
        || matches!(instance.observed, ObservedState::Running { .. })
}

// A guest's children draw from their parent's budget, which was charged when
// the parent started.
pub(crate) fn is_child(connection: &Connection, launch: RequestId) -> Result<bool> {
    records::exists(connection, IS_CHILD, [launch])
}

pub(crate) fn is_child_instance(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, IS_CHILD_INSTANCE, [instance])
}

// A budget that is used up.
pub struct Spent {
    pub reason: String,

    // When its next period begins.
    pub until: UnixMillis,
}

// The first budget used up as of the last usage sample, among those that
// `counts` takes by level and measure; a budget on a level counts that level's
// subtree. With `Overrun::Stop`, only budgets that stop count; every budget
// refuses.
pub(crate) fn spent(
    connection: &Connection,
    terms: &Terms,
    overrun: Overrun,
    counts: impl Fn(usize, &Measure) -> bool,
) -> Result<Option<Spent>> {
    let Some(sampled_at) = metering::sampled_at(connection)? else {
        return Ok(None);
    };

    for (level, layer, budget) in terms.budgets() {
        if overrun == Overrun::Stop && budget.overrun != Overrun::Stop
            || !counts(level, &budget.measure)
        {
            continue;
        }

        let project = terms.levels[level].project;
        let from = budget.period.start(sampled_at);
        if metering::percent_used(connection, project, budget, from)? >= FULL {
            return Ok(Some(Spent {
                reason: terms.describe_budget(level, layer, budget),
                until: budget.period.end(sampled_at),
            }));
        }
    }
    Ok(None)
}

// Refuses something that draws on a budget that is used up.
pub(crate) fn check_budgets(
    connection: &Connection,
    terms: &Terms,
    draws: impl Fn(&Measure) -> bool,
) -> Result<()> {
    match spent(connection, terms, Overrun::Refuse, |_, measure| {
        draws(measure)
    })? {
        Some(spent) => Err(StoreError::quota_exceeded(spent.reason)),
        None => Ok(()),
    }
}

// The GPU kinds that a used-up budget of their own closes, with why.
pub(crate) fn spent_kinds(
    connection: &Connection,
    terms: &Terms,
) -> Result<BTreeMap<Kind, String>> {
    let budgeted: BTreeSet<&Kind> = terms
        .budgets()
        .filter_map(|(_, _, budget)| match &budget.measure {
            Measure::Item(item) => item.gpu.as_ref(),
            Measure::Cost => None,
        })
        .collect();
    let mut closed = BTreeMap::new();
    for kind in budgeted {
        let of_kind = |_: usize, measure: &Measure| matches!(measure, Measure::Item(item) if item.gpu.as_ref() == Some(kind));
        if let Some(spent) = spent(connection, terms, Overrun::Refuse, of_kind)? {
            closed.insert(kind.clone(), spent.reason);
        }
    }
    Ok(closed)
}

// The project and its ancestors refuse new work while any of them is
// suspended or being purged; a level above the caller is not named.
fn check_open(path: &[Project], adds: bool, home: Option<ProjectId>) -> Result<()> {
    let visible = |index: usize| match home {
        None => true,
        Some(home) => path[..=index].iter().any(|level| level.id == home),
    };
    for (index, level) in path.iter().enumerate() {
        let name = visible(index).then_some(level.path.as_str());
        if level.removal.is_some() {
            return Err(StoreError::conflict(match name {
                Some(name) => format!("project {name} is being purged"),
                None => "a parent project is being purged".to_owned(),
            }));
        }

        if adds && level.suspension.is_some() {
            return Err(StoreError::conflict(match name {
                Some(name) => {
                    format!("project {name} is suspended; it starts nothing until it is resumed")
                }
                None => "a parent project is suspended".to_owned(),
            }));
        }
    }
    Ok(())
}

// Refuses work for a project that starts nothing, such as a call that no
// sandbox would take.
pub(crate) fn check_starts(connection: &Connection, project: ProjectId) -> Result<()> {
    check_open(&path_to(connection, project)?, true, None)
}

// A project being purged admits nothing, so that its contents only shrink.
pub(crate) fn check_removal(project: &Project) -> Result<()> {
    if project.removal.is_some() {
        return Err(StoreError::conflict(format!(
            "project {} is being purged",
            project.name
        )));
    }
    Ok(())
}

// Refuses a change that would take the project, or the subtree of any level
// above it, past a limit. Only the limits the change adds to are checked, so a
// lowered quota stops nothing that runs. `home` is the caller's own project,
// which decides what refusals name.
pub(crate) fn admit(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    needed: &Usage,
) -> Result<()> {
    admit_launch(connection, home, project, None, needed)
}

// Admits the creation of a pending replica's instance, which usage already
// counts as promised.
pub(crate) fn admit_launch(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    launch: Option<RequestId>,
    needed: &Usage,
) -> Result<()> {
    let path = path_to(connection, project)?;
    let adds = Limit::ALL
        .iter()
        .copied()
        .any(|limit| needed.get(limit) > 0);
    check_open(&path, adds, home)?;
    let terms = terms_for(connection, project, home)?;

    // A used-up budget refuses only work that would draw on it.
    if adds {
        check_budgets(connection, &terms, |measure| measure.drawn_by(needed))?;
    }

    for (level, at) in terms.levels.iter().enumerate() {
        let limited = Limit::ALL
            .iter()
            .copied()
            .any(|limit| needed.get(limit) > 0 && terms.level_limit(level, limit).is_some());
        if !limited {
            continue;
        }

        let used = usage_except(connection, at.project, launch)?;
        if let Some(shortfall) = used.exceeds(needed, &terms, level) {
            return Err(StoreError::quota_exceeded(terms.describe(&shortfall)));
        }
    }
    Ok(())
}

// Admits one more record of a counted kind, such as a pool.
pub(crate) fn admit_record(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    limit: Limit,
) -> Result<()> {
    admit_records(connection, home, project, limit, 1)
}

// Admits `needed` more: every level's limit first, so that a full project hears
// about its own limits, then the cluster's.
pub(crate) fn admit_records(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    limit: Limit,
    needed: u64,
) -> Result<()> {
    let path = path_to(connection, project)?;
    check_open(&path, false, home)?;
    let terms = terms_for(connection, project, home)?;
    for (level, at) in terms.levels.iter().enumerate() {
        if let Some(bound) = terms.level_limit(level, limit) {
            let used = count(connection, Scope::Subtree(at.project), limit)?;
            if used + needed > bound.value {
                return Err(StoreError::quota_exceeded(terms.describe(&Shortfall {
                    limit,
                    level,
                    used,
                    needed,
                    maximum: bound.value,
                })));
            }
        }
    }
    admit_cluster_records(connection, limit, needed)
}

// Admits one more record of a kind whose limit is the same in every project
// and not in the quota, such as a hook. `query` counts the project's.
pub(crate) fn admit_counted(
    connection: &Connection,
    home: Option<ProjectId>,
    project: ProjectId,
    query: &str,
    maximum: u64,
    kind: &str,
) -> Result<()> {
    check_open(&path_to(connection, project)?, false, home)?;
    records::ensure_capacity(connection, query, [project], maximum, || {
        StoreError::quota_exceeded(format!("a project has at most {maximum} {kind}"))
    })
}

// The sum of `bytes` over the projects in `scope`, in MiB.
pub(crate) fn stored_mib(connection: &Connection, bytes: &str, scope: Scope) -> Result<u64> {
    let bytes: Option<u64> = records::value(connection, bytes, [scope.glob()])?;
    Ok(bytes.unwrap_or_default().div_ceil(MIB))
}

// Whether the project, or a level above it with everything below that, stores
// as much as the level's `limit` allows, by `stored`.
pub(crate) fn storage_full(
    connection: &Connection,
    project: ProjectId,
    limit: Limit,
    stored: fn(&Connection, Scope) -> Result<u64>,
) -> Result<bool> {
    let terms = terms(connection, project)?;
    for (level, at) in terms.levels.iter().enumerate() {
        if let Some(bound) = terms.level_limit(level, limit)
            && stored(connection, Scope::Subtree(at.project))? >= bound.value
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn admit_cluster_records(
    connection: &Connection,
    limit: Limit,
    needed: u64,
) -> Result<()> {
    if let Some(cap) = limit.cluster_cap()
        && count(connection, Scope::All, limit)? + needed > cap
    {
        return Err(StoreError::quota_exceeded(format!(
            "the cluster holds its maximum of {cap} {}",
            limit.unit()
        )));
    }
    Ok(())
}

// Admits one more entry to a queue that every project shares. `query` counts
// the entries of the project it binds, or of every project for NULL.
pub(crate) fn admit_queued(
    connection: &Connection,
    project: ProjectId,
    query: &str,
    capacity: u64,
    queue: &str,
) -> Result<()> {
    check_open(&path_to(connection, project)?, true, None)?;

    let held = records::count(connection, query, [Scope::Project(project).glob()])?;
    let queued = records::count(connection, query, [Scope::All.glob()])?;
    match queue_refusal(queue, capacity, project, held, queued) {
        Some(refusal) => Err(StoreError::busy(refusal)),
        None => Ok(()),
    }
}
