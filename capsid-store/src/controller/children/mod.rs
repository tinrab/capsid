use std::collections::BTreeSet;

use capsid_database::{Resource, Result, StoreError, records};
use capsid_model::{
    DesiredState, Instance, InstanceId, NAME, ObservedState, RequestId, Valid, Validate,
    WorkloadId, bucket,
    ledger::Access,
    placement::Rules,
    time::UnixMillis,
    workload::{Lifecycle, Spec, Template, Workload},
};
use rusqlite::{Connection, params};

use crate::{
    controller::{
        ControllerStore,
        workloads::{self, Owner, deploy, owner, revision},
    },
    receipts::{self, RequestKind},
};

const CHILDREN: &str = "
    SELECT c.name, w.record FROM guest_children c
    JOIN workload_records w ON w.id = c.workload
    WHERE c.parent = ?1
    ORDER BY c.name";

const ACTIVE_CHILDREN: &str = "
    SELECT c.workload, i.record FROM guest_children c
    JOIN workloads w ON w.id = c.workload
    LEFT JOIN instances i ON i.id = c.parent
    WHERE w.state = 'active'";

const PARENT: &str = "SELECT parent FROM guest_children WHERE workload = ?1";

const CHILD: &str = "SELECT workload FROM guest_children WHERE parent = ?1 AND name = ?2";

const INSERT_CHILD: &str = "
    INSERT INTO guest_children (workload, parent, name) VALUES (?1, ?2, ?3)
    ON CONFLICT(workload) DO NOTHING";

pub struct Child {
    pub name: String,

    pub workload: Workload,
}

// A child's definition after its parent's checks, on the parent's runtime and
// placement, so its image resolves against what will run.
pub struct ChildDefinition {
    name: String,

    spec: Valid<Spec>,
}

impl ChildDefinition {
    pub fn create(parent: &Instance, mut spec: Spec) -> Result<Self> {
        let name = spec.template.name.clone();
        NAME.validate(&name)?;
        check_definition(parent, &spec)?;
        // Children follow their parent: onto its runtime, no higher than its
        // priority, and onto workers that carry its labels.
        spec.template.launch.runtime = parent.spec.runtime;
        spec.template.launch.priority = spec.template.launch.priority.min(parent.spec.priority);
        spec.template.launch.preemptible |= parent.spec.preemptible;
        spec.template.launch.placement = Rules {
            labels: parent.spec.placement.labels.clone(),
            tolerate: parent.spec.placement.tolerate.clone(),
            ..Rules::default()
        };
        spec.template.name = workload_name(parent.id, &name);
        Ok(Self {
            name,
            spec: Valid::create(spec)?,
        })
    }
}

struct Charge {
    vcpus: u32,

    memory_mib: u32,
}

fn workload_name(parent: InstanceId, name: &str) -> String {
    let parent = parent.to_string();
    format!("{name}-{}", &parent[..8])
}

fn current(connection: &Connection, parent: InstanceId) -> Result<Vec<Child>> {
    let rows = records::rows(connection, CHILDREN, [parent], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut children = Vec::new();
    for (name, record) in rows {
        let workload: Workload = records::decode(&record)?;
        if workload.state != Lifecycle::Removed {
            children.push(Child { name, workload });
        }
    }
    Ok(children)
}

const MAX_DEPTH: usize = 4;

fn charge(template: &Template, replicas: u16) -> Charge {
    let replicas = u32::from(replicas);
    let (own_cpu, own_memory) = template
        .launch
        .children
        .as_ref()
        .map_or((0, 0), |own| (u32::from(own.vcpus), own.memory_mib));
    Charge {
        vcpus: (u32::from(template.launch.resources.vcpus) + own_cpu) * replicas,
        memory_mib: template
            .launch
            .resources
            .memory_mib
            .saturating_add(own_memory)
            .saturating_mul(replicas),
    }
}

fn depth(connection: &Connection, mut instance: InstanceId) -> Result<usize> {
    let mut depth = 0;
    while let Some(workload) = owner(connection, instance)? {
        let Some(parent) = records::value::<InstanceId>(connection, PARENT, [workload.id])? else {
            break;
        };
        instance = parent;
        depth += 1;
        if depth > MAX_DEPTH {
            break;
        }
    }
    Ok(depth)
}

fn check_definition(parent: &Instance, spec: &Spec) -> Result<()> {
    let budget = parent
        .spec
        .children
        .as_ref()
        .ok_or_else(|| StoreError::denied("this sandbox declares no children budget"))?;
    if !budget.images.contains(&spec.template.launch.image) {
        return Err(StoreError::denied(
            "the children budget does not allow this image",
        ));
    }

    if !spec.template.launch.published_ports.is_empty()
        || !spec.template.launch.mounts.is_empty()
        || !spec.template.launch.workspaces.is_empty()
        || spec.template.launch.private_network.is_some()
        || !spec.template.launch.secrets.is_empty()
        || spec.autoscale.is_some()
        || spec.template.launch.placement != Rules::default()
    {
        return Err(StoreError::denied(
            "children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, or choose placement",
        ));
    }

    // A parent's budget counts no GPUs, so its children could take every one.
    if spec.template.launch.resources.gpu.is_some() {
        return Err(StoreError::denied("children cannot have GPUs"));
    }

    // A child reads no event kind its parent cannot.
    if !spec.template.launch.events.is_subset(&parent.spec.events) {
        return Err(StoreError::denied(
            "a child can read only event kinds its parent reads",
        ));
    }

    // A child may mount only bundles its parent has, such as the code it runs.
    if !spec.template.launch.bundles.iter().all(|mount| {
        parent
            .spec
            .bundles
            .iter()
            .any(|own| own.bundle == mount.bundle)
    }) {
        return Err(StoreError::denied(
            "a child can mount only its parent's bundles",
        ));
    }

    if let Some(own) = &spec.template.launch.children {
        own.validate()?;
        if !own.images.iter().all(|image| budget.images.contains(image)) {
            return Err(StoreError::denied(
                "a child's children budget may name only its parent's images",
            ));
        }
    }

    if !parent
        .spec
        .egress
        .permits_child(&spec.template.launch.egress)
    {
        return Err(StoreError::denied(
            "a child cannot reach further than its parent",
        ));
    }

    for binding in &spec.template.launch.buckets {
        let granted = parent
            .spec
            .buckets
            .iter()
            .find(|own| own.name == binding.name)
            .ok_or_else(|| StoreError::denied("a child can bind only its parent's buckets"))?;
        if binding.access == bucket::Access::Write && granted.access != bucket::Access::Write {
            return Err(StoreError::denied(
                "a child cannot write a bucket its parent only reads",
            ));
        }
    }

    for binding in &spec.template.launch.ledgers {
        let granted = parent
            .spec
            .ledgers
            .iter()
            .find(|own| own.name == binding.name)
            .ok_or_else(|| StoreError::denied("a child can bind only its parent's ledgers"))?;
        if binding.access == Access::Append && granted.access != Access::Append {
            return Err(StoreError::denied(
                "a child cannot write a ledger its parent only reads",
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub fn spawn_child(
        &mut self,
        parent: &Instance,
        request_id: RequestId,
        child: ChildDefinition,
        wall: UnixMillis,
    ) -> Result<Child> {
        let ChildDefinition { name, spec } = child;
        let by = self.requester();
        let tx = self.connection.write()?;
        if receipts::get::<workloads::Request>(&tx, self.scope, RequestKind::Workload, request_id)?
            .is_none()
        {
            let budget =
                parent.spec.children.as_ref().ok_or_else(|| {
                    StoreError::denied("this sandbox declares no children budget")
                })?;
            if depth(&tx, parent.id)? >= MAX_DEPTH {
                return Err(StoreError::denied(
                    "this tree of children is already four levels deep",
                ));
            }

            let children = current(&tx, parent.id)?;
            if children.iter().any(|child| child.name == name) {
                return Err(StoreError::conflict(format!("child {name} already exists")));
            }

            if children.len() >= usize::from(budget.max) {
                return Err(StoreError::quota_exceeded(
                    "the children budget allows no more children",
                ));
            }

            let mut total = charge(&spec.template, spec.replicas);
            for child in &children {
                let existing = revision(&tx, child.workload.revision)?.spec;
                let charged = charge(&existing, child.workload.desired_replicas);
                total.vcpus += charged.vcpus;
                total.memory_mib = total.memory_mib.saturating_add(charged.memory_mib);
            }
            if total.vcpus > u32::from(budget.vcpus) || total.memory_mib > budget.memory_mib {
                return Err(StoreError::quota_exceeded(
                    "the children budget has no CPU or memory left for this child",
                ));
            }
        }

        let workload = deploy(
            &tx,
            &by,
            parent.project,
            request_id,
            spec,
            Owner::Project,
            wall,
        )?;
        records::execute(&tx, INSERT_CHILD, params![workload.id, parent.id, name])?;
        tx.commit()?;
        Ok(Child { name, workload })
    }

    pub fn list_children(&self, parent: InstanceId) -> Result<Vec<Child>> {
        current(&self.connection, parent)
    }

    pub fn find_child(&self, parent: InstanceId, name: &str) -> Result<Workload> {
        let tx = self.connection.snapshot()?;
        let id = records::value::<WorkloadId>(&tx, CHILD, params![parent, name])?
            .ok_or_else(|| StoreError::missing(Resource::Workload, name))?;
        workloads::find(&tx, id)
    }

    pub fn list_orphaned_children(&self) -> Result<Vec<WorkloadId>> {
        let rows = records::rows(&self.connection, ACTIVE_CHILDREN, [], |row| {
            Ok((
                row.get::<_, WorkloadId>(0)?,
                row.get::<_, Option<String>>(1)?,
            ))
        })?;
        let mut orphaned = BTreeSet::new();
        for (workload, parent) in rows {
            let ended = match parent {
                None => true,
                Some(record) => {
                    let parent: Instance = records::decode(&record)?;
                    parent.desired != DesiredState::Running
                        || matches!(
                            parent.observed,
                            ObservedState::Stopped { .. }
                                | ObservedState::Failed { .. }
                                | ObservedState::Removed
                        )
                }
            };
            if ended {
                orphaned.insert(workload);
            }
        }
        Ok(orphaned.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;
