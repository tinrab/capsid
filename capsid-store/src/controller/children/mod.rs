use std::collections::BTreeSet;

use capsid_model::{
    DesiredState, Instance, InstanceId, NAME, ObservedState, RequestId, Source, Valid, WorkloadId,
    ledger::Access,
    run::RunSource,
    workload::{Lifecycle, Placement, Spec, Template, Workload},
};
use rusqlite::{Connection, OptionalExtension, params};

use crate::controller::{
    ControllerStore, Resource, StoreError,
    receipts::{self, RequestKind},
    records,
    workloads::{self, deploy_with_source, find, owner, revision},
};

const CHILDREN: &str = "
    SELECT c.name, w.record FROM guest_children c
    JOIN workloads w ON w.id = c.workload
    WHERE c.parent = ?1
    ORDER BY c.name";

const ACTIVE_CHILDREN: &str = "
    SELECT c.workload, i.record FROM guest_children c
    JOIN workloads w ON w.id = c.workload
    LEFT JOIN instances i ON i.id = c.parent
    WHERE json_extract(w.record, '$.state.kind') = 'active'";

const INSERT_CHILD: &str = "
    INSERT INTO guest_children (workload, parent, name) VALUES (?1, ?2, ?3)
    ON CONFLICT(workload) DO NOTHING";

pub struct Child {
    pub name: String,

    pub workload: Workload,
}

// A child's definition after its parent's checks, on the parent's runtime and
// placement, so a template source resolves against what will run.
pub struct ChildDefinition {
    name: String,

    spec: Valid<Spec>,
}

impl ChildDefinition {
    pub fn create(parent: &Instance, mut spec: Spec) -> Result<Self, StoreError> {
        let name = spec.template.name.clone();
        NAME.validate(&name)?;
        check_definition(parent, &spec)?;
        // Children follow their parent: onto its runtime and isolation, and
        // onto enrolled workers when it runs on one.
        spec.template.launch.runtime = parent.spec.runtime;
        spec.template.launch.isolation = parent.spec.isolation;
        if parent.worker.is_some() {
            spec.template.placement = Placement::Cluster {
                labels: Default::default(),
            };
        }

        spec.template.name = workload_name(parent.id, &name);
        Ok(Self {
            name,
            spec: Valid::create(spec)?,
        })
    }

    pub fn spec(&self) -> &Valid<Spec> {
        &self.spec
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

fn current(connection: &Connection, parent: InstanceId) -> Result<Vec<Child>, StoreError> {
    let rows = connection
        .prepare_cached(CHILDREN)?
        .query_map([parent], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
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

fn depth(connection: &Connection, mut instance: InstanceId) -> Result<usize, StoreError> {
    let mut depth = 0;
    while let Some(workload) = owner(connection, instance)? {
        let parent: Option<InstanceId> = connection
            .query_row(
                "SELECT parent FROM guest_children WHERE workload = ?1",
                [workload.id],
                |row| row.get(0),
            )
            .optional()?;
        let Some(parent) = parent else { break };
        instance = parent;
        depth += 1;
        if depth > MAX_DEPTH {
            break;
        }
    }
    Ok(depth)
}

fn check_definition(parent: &Instance, spec: &Spec) -> Result<(), StoreError> {
    let budget = parent
        .spec
        .children
        .as_ref()
        .ok_or_else(|| StoreError::denied("this sandbox declares no children budget"))?;
    let allowed = match &spec.template.launch.source {
        Source::Image(image) => budget.images.contains(image),
        Source::Template(template) => budget.templates.contains(template),
    };
    if !allowed {
        return Err(StoreError::denied(
            "the children budget does not allow this image or template",
        ));
    }

    if !spec.template.launch.published_ports.is_empty()
        || !spec.template.launch.mounts.is_empty()
        || !spec.template.launch.workspaces.is_empty()
        || spec.template.launch.private_network.is_some()
        || !spec.template.launch.secret_environment.is_empty()
        || spec.template.http.is_some()
        || spec.autoscale.is_some()
        || spec.template.placement != Placement::Local
    {
        return Err(StoreError::denied(
            "children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, or choose placement",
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
        if !own.images.iter().all(|image| budget.images.contains(image))
            || !own
                .templates
                .iter()
                .all(|template| budget.templates.contains(template))
        {
            return Err(StoreError::denied(
                "a child's children budget may name only its parent's images and templates",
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
        source: Option<&RunSource>,
    ) -> Result<Child, StoreError> {
        let ChildDefinition { name, spec } = child;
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

        let workload = deploy_with_source(
            &tx,
            parent.project,
            request_id,
            spec,
            source,
            self.actor.clone(),
        )?;
        tx.execute(INSERT_CHILD, params![workload.id, parent.id, name])?;
        tx.commit()?;
        Ok(Child { name, workload })
    }

    pub fn list_children(&self, parent: InstanceId) -> Result<Vec<Child>, StoreError> {
        current(&self.connection, parent)
    }

    pub fn find_child(&self, parent: InstanceId, name: &str) -> Result<Workload, StoreError> {
        let id: Option<String> = self
            .connection
            .query_row(
                "SELECT workload FROM guest_children WHERE parent = ?1 AND name = ?2",
                params![parent, name],
                |row| row.get(0),
            )
            .optional()?;
        let id = id.ok_or_else(|| StoreError::not_found(Resource::Workload, name))?;
        find(&self.connection, None, &id)
    }

    pub fn list_orphaned_children(&self) -> Result<Vec<WorkloadId>, StoreError> {
        let rows = self
            .connection
            .prepare_cached(ACTIVE_CHILDREN)?
            .query_map([], |row| {
                Ok((
                    row.get::<_, WorkloadId>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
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
