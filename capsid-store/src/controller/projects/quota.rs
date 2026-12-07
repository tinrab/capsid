use capsid_database::{Result, StoreError, records};
use capsid_model::{
    ChildBudget, DesiredState, Instance, InstanceId, InstanceSpec, Launch, ObservedState,
    ProjectId, RequestId, Resources,
    profile::Terms,
    project::{Limit, Overrun, Project, Shortfall, Usage, queue_refusal},
    usage::{MILLI, Meter},
};
use rusqlite::Connection;

use crate::controller::{
    ControllerStore, metering,
    projects::{
        find, terms_of,
        usage::{count, usage_except},
    },
};

const CHILD: &str = "
    SELECT EXISTS(SELECT 1 FROM workload_launches l
        JOIN guest_children g ON g.workload = l.workload
        WHERE l.request = ?1)";

const CHILD_INSTANCE: &str = "
    SELECT EXISTS(SELECT 1 FROM instances i
        JOIN workload_launches l ON l.request = i.creation_request
        JOIN guest_children g ON g.workload = l.workload
        WHERE i.id = ?1)";

fn compute(resources: &Resources, children: Option<&ChildBudget>) -> Usage {
    let (vcpus, memory_mib) = children.map_or((0, 0), |budget| (budget.vcpus, budget.memory_mib));
    Usage {
        vcpus: u64::from(resources.vcpus) + u64::from(vcpus),
        memory_mib: u64::from(resources.memory_mib) + u64::from(memory_mib),
        gpus: u64::from(resources.gpus),
        ..Usage::default()
    }
}

fn created(resources: &Resources, children: Option<&ChildBudget>) -> Usage {
    Usage {
        instances: 1,
        disk_mib: u64::from(resources.writable_mib),
        ..compute(resources, children)
    }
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

// A checkpoint before its capture finishes: at most the guest's memory and its
// writable disk.
pub(crate) fn capture_estimate(spec: &InstanceSpec) -> Usage {
    Usage {
        snapshot_mib: u64::from(spec.resources.memory_mib) + u64::from(spec.resources.writable_mib),
        ..Usage::default()
    }
}

pub(crate) fn counts_running(instance: &Instance) -> bool {
    instance.desired == DesiredState::Running
        || matches!(instance.observed, ObservedState::Running { .. })
}

// A guest's children draw from their parent's budget, which was charged when
// the parent started.
pub(crate) fn is_child(connection: &Connection, launch: RequestId) -> Result<bool> {
    records::exists(connection, CHILD, [launch])
}

pub(crate) fn is_child_instance(connection: &Connection, instance: InstanceId) -> Result<bool> {
    records::exists(connection, CHILD_INSTANCE, [instance])
}

impl ControllerStore {
    // Why a launch of this template waits, naming the limit it would pass.
    pub fn quota_blocker(&self, project: ProjectId, launch: &Launch) -> Result<Option<String>> {
        Ok(admit(&self.connection, project, &replicas(launch, 1))
            .err()
            .map(|error| error.to_string()))
    }
}

// Why the first of the project's budgets on a meter that `counts` is used up
// as of the last usage sample. With `Overrun::Stop`, only budgets that stop
// count; every budget refuses.
pub(crate) fn spent(
    connection: &Connection,
    project: ProjectId,
    terms: &Terms,
    overrun: Overrun,
    counts: impl Fn(Meter) -> bool,
) -> Result<Option<String>> {
    let Some(sampled_at) = metering::sampled_at(connection)? else {
        return Ok(None);
    };

    for (layer, budget) in terms.budgets() {
        if overrun == Overrun::Stop && budget.overrun != Overrun::Stop || !counts(budget.meter) {
            continue;
        }

        let from = budget.period.start(sampled_at);
        let used = metering::metered_since(connection, project, budget.meter, from)?;
        if used >= budget.amount.saturating_mul(MILLI) {
            return Ok(Some(terms.describe_budget(layer, budget)));
        }
    }
    Ok(None)
}

fn suspended(project: &str) -> StoreError {
    StoreError::conflict(format!(
        "project {project} is suspended; it starts nothing until it is resumed"
    ))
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

// Refuses a change that would take the project past a limit. Only the limits
// the change adds to are checked, so a lowered quota stops nothing that runs.
pub(crate) fn admit(connection: &Connection, project: ProjectId, needed: &Usage) -> Result<()> {
    admit_launch(connection, project, None, needed)
}

// Admits the creation of a pending replica's instance, which usage already
// counts as promised.
pub(crate) fn admit_launch(
    connection: &Connection,
    project: ProjectId,
    launch: Option<RequestId>,
    needed: &Usage,
) -> Result<()> {
    let project = find(connection, project)?;
    check_removal(&project)?;
    let terms = terms_of(connection, &project)?;
    let adds = Limit::ALL.into_iter().any(|limit| needed.get(limit) > 0);
    if adds && project.suspension.is_some() {
        return Err(suspended(&project.name));
    }

    // Budgets on script meters bound scripts, not the instances that host
    // them.
    if adds
        && let Some(reason) = spent(connection, project.id, &terms, Overrun::Refuse, |meter| {
            !meter.is_script()
        })?
    {
        return Err(StoreError::quota_exceeded(reason));
    }

    let limited = Limit::ALL
        .into_iter()
        .any(|limit| needed.get(limit) > 0 && terms.limit(limit).is_some());
    if !limited {
        return Ok(());
    }

    let used = usage_except(connection, project.id, launch)?;
    match used.exceeds(needed, &terms) {
        Some(shortfall) => Err(StoreError::quota_exceeded(terms.describe(&shortfall))),
        None => Ok(()),
    }
}

// Admits one more record of a counted kind, such as a pool: the project's limit
// first, so that a full project hears about its own limit, then the cluster's.
pub(crate) fn admit_record(
    connection: &Connection,
    project: ProjectId,
    limit: Limit,
) -> Result<()> {
    let record = find(connection, project)?;
    check_removal(&record)?;
    let terms = terms_of(connection, &record)?;
    if let Some(maximum) = terms.limit(limit) {
        let used = count(connection, Some(project), limit)?;
        if used >= maximum {
            return Err(StoreError::quota_exceeded(terms.describe(&Shortfall {
                limit,
                used,
                needed: 1,
                maximum,
            })));
        }
    }
    admit_cluster_record(connection, limit)
}

pub(crate) fn admit_cluster_record(connection: &Connection, limit: Limit) -> Result<()> {
    if let Some(cap) = limit.cluster_cap()
        && count(connection, None, limit)? >= cap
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
    let record = find(connection, project)?;
    check_removal(&record)?;
    if record.suspension.is_some() {
        return Err(suspended(&record.name));
    }

    let held = records::count(connection, query, [Some(project)])?;
    let queued = records::count(connection, query, [Option::<ProjectId>::None])?;
    match queue_refusal(queue, capacity, project, held, queued) {
        Some(refusal) => Err(StoreError::busy(refusal)),
        None => Ok(()),
    }
}
