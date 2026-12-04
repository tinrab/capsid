use capsid_model::{
    ChildBudget, DesiredState, Instance, InstanceId, InstanceSpec, Launch, ObservedState,
    ProjectId, RequestId, Resources,
    project::{Limit, Usage},
};
use rusqlite::Connection;

use crate::controller::projects::{find, usage::usage_except};
use capsid_database::{StoreError, records};
use crate::controller::ControllerStore;

const CHILD: &str = "
    SELECT EXISTS(SELECT 1 FROM workload_launches l
        JOIN guest_children g ON g.workload = l.workload
        WHERE l.request = ?1)";

const CHILD_INSTANCE: &str = "
    SELECT EXISTS(SELECT 1 FROM instances i
        JOIN workload_launches l ON l.request = i.creation_request
        JOIN guest_children g ON g.workload = l.workload
        WHERE i.id = ?1)";

pub(crate) const MIB: u64 = 1024 * 1024;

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
pub(crate) fn is_child(connection: &Connection, launch: RequestId) -> Result<bool, StoreError> {
    records::exists(connection, CHILD, [launch])
}

pub(crate) fn is_child_instance(
    connection: &Connection,
    instance: InstanceId,
) -> Result<bool, StoreError> {
    records::exists(connection, CHILD_INSTANCE, [instance])
}

impl ControllerStore {
    // Why a launch of this template waits, naming the limit it would pass.
    pub fn quota_blocker(
        &self,
        project: ProjectId,
        launch: &Launch,
    ) -> Result<Option<String>, StoreError> {
        Ok(admit(&self.connection, project, &replicas(launch, 1))
            .err()
            .map(|error| error.to_string()))
    }
}

// Refuses a change that would take the project past a limit. Only the limits
// the change adds to are checked, so a lowered quota stops nothing that runs.
pub(crate) fn admit(
    connection: &Connection,
    project: ProjectId,
    needed: &Usage,
) -> Result<(), StoreError> {
    admit_launch(connection, project, None, needed)
}

// Admits the creation of a pending replica's instance, which usage already
// counts as promised.
pub(crate) fn admit_launch(
    connection: &Connection,
    project: ProjectId,
    launch: Option<RequestId>,
    needed: &Usage,
) -> Result<(), StoreError> {
    let project = find(connection, project)?;
    let limited = Limit::ALL
        .into_iter()
        .any(|limit| needed.get(limit) > 0 && project.quota.get(limit).is_some());
    if !limited {
        return Ok(());
    }

    let used = usage_except(connection, project.id, launch)?;
    match used.exceeds(needed, &project.quota) {
        Some(shortfall) => Err(StoreError::quota_exceeded(
            shortfall.describe(&project.name),
        )),
        None => Ok(()),
    }
}
