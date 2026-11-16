use std::collections::BTreeSet;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{
    ControllerStore, Resource, StoreError,
    workloads::{deploy_with_source, find, owner, request, revision},
};
use crate::{
    domain::{
        DesiredState, Instance, InstanceId, NAME, ObservedState, RequestId, Source, WorkloadId,
        ledger::Access,
    },
    workload::{Lifecycle, Placement, Spec, Template, Workload},
};

pub(crate) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS guest_children(
            workload TEXT PRIMARY KEY, parent TEXT NOT NULL, name TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS guest_children_parent ON guest_children(parent);",
    )?;
    Ok(())
}

fn workload_name(parent: InstanceId, name: &str) -> String {
    let parent = parent.to_string();
    format!("{name}-{}", &parent[..8])
}

fn current(
    connection: &Connection,
    parent: InstanceId,
) -> Result<Vec<(String, Workload)>, StoreError> {
    let mut statement = connection.prepare(
        "SELECT c.name, w.record FROM guest_children c JOIN workloads w ON w.id=c.workload
         WHERE c.parent=?1 ORDER BY c.name",
    )?;
    let rows = statement
        .query_map([parent.to_string()], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(|(name, record)| Ok((name, serde_json::from_str::<Workload>(&record)?)))
        .filter(|child| !matches!(child, Ok((_, workload)) if workload.state == Lifecycle::Removed))
        .collect()
}

const MAX_DEPTH: usize = 4;

fn charge(template: &Template, replicas: u16) -> (u32, u32) {
    let replicas = u32::from(replicas);
    let (own_cpu, own_memory) = template
        .launch
        .children
        .as_ref()
        .map_or((0, 0), |own| (u32::from(own.vcpus), own.memory_mib));
    (
        (u32::from(template.launch.resources.vcpus) + own_cpu) * replicas,
        template
            .launch
            .resources
            .memory_mib
            .saturating_add(own_memory)
            .saturating_mul(replicas),
    )
}

fn depth(connection: &Connection, mut instance: InstanceId) -> Result<usize, StoreError> {
    let mut depth = 0;
    while let Some(workload) = owner(connection, instance)? {
        let parent: Option<String> = connection
            .query_row(
                "SELECT parent FROM guest_children WHERE workload=?1",
                [workload.id.to_string()],
                |row| row.get(0),
            )
            .optional()?;
        let Some(parent) = parent else { break };
        instance = parent
            .parse()
            .map_err(|_| StoreError::Corrupt("child parent"))?;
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
        .ok_or_else(|| StoreError::Denied("this sandbox declares no children budget".into()))?;
    let Source::Image(image) = &spec.template.launch.source else {
        return Err(StoreError::Denied(
            "children start from an image in the budget".into(),
        ));
    };
    if !budget.images.contains(image) {
        return Err(StoreError::Denied(
            "the children budget does not allow this image".into(),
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
        return Err(StoreError::Denied("children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, or choose placement".into()));
    }

    if let Some(own) = &spec.template.launch.children {
        own.validate()?;
        if !own.images.iter().all(|image| budget.images.contains(image)) {
            return Err(StoreError::Denied(
                "a child's children budget may name only its parent's images".into(),
            ));
        }
    }

    if !parent
        .spec
        .egress
        .permits_child(&spec.template.launch.egress)
    {
        return Err(StoreError::Denied(
            "a child cannot reach further than its parent".into(),
        ));
    }

    for binding in &spec.template.launch.ledgers {
        let granted = parent
            .spec
            .ledgers
            .iter()
            .find(|own| own.name == binding.name)
            .ok_or_else(|| {
                StoreError::Denied("a child can bind only its parent's ledgers".into())
            })?;
        if binding.access == Access::Append && granted.access != Access::Append {
            return Err(StoreError::Denied(
                "a child cannot write a ledger its parent only reads".into(),
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    pub(crate) fn spawn_child(
        &mut self,
        parent: &Instance,
        request_id: RequestId,
        mut spec: Spec,
    ) -> Result<(String, Workload), StoreError> {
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
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if request(&tx, request_id)?.is_none() {
            let budget = parent.spec.children.as_ref().ok_or_else(|| {
                StoreError::Denied("this sandbox declares no children budget".into())
            })?;
            if depth(&tx, parent.id)? >= MAX_DEPTH {
                return Err(StoreError::Denied(
                    "this tree of children is already four levels deep".into(),
                ));
            }

            let children = current(&tx, parent.id)?;
            if children.iter().any(|(existing, _)| *existing == name) {
                return Err(StoreError::Conflict(format!("child {name} already exists")));
            }

            if children.len() >= usize::from(budget.max) {
                return Err(StoreError::QuotaExceeded(
                    "the children budget allows no more children",
                ));
            }

            let (mut cpu, mut memory) = charge(&spec.template, spec.replicas);
            for (_, child) in &children {
                let existing = revision(&tx, child.revision)?.spec;
                let (child_cpu, child_memory) = charge(&existing, child.desired_replicas);
                cpu += child_cpu;
                memory = memory.saturating_add(child_memory);
            }
            if cpu > u32::from(budget.vcpus) || memory > budget.memory_mib {
                return Err(StoreError::QuotaExceeded(
                    "the children budget has no CPU or memory left for this child",
                ));
            }
        }

        let workload = deploy_with_source(&tx, request_id, spec, None)?;
        tx.execute(
            "INSERT INTO guest_children(workload,parent,name) VALUES(?1,?2,?3)
             ON CONFLICT(workload) DO NOTHING",
            params![workload.id.to_string(), parent.id.to_string(), name],
        )?;
        tx.commit()?;
        Ok((name, workload))
    }

    pub(crate) fn children(
        &self,
        parent: InstanceId,
    ) -> Result<Vec<(String, Workload)>, StoreError> {
        current(&self.connection, parent)
    }

    pub(crate) fn child(&self, parent: InstanceId, name: &str) -> Result<Workload, StoreError> {
        let id: Option<String> = self
            .connection
            .query_row(
                "SELECT workload FROM guest_children WHERE parent=?1 AND name=?2",
                params![parent.to_string(), name],
                |row| row.get(0),
            )
            .optional()?;
        let id = id.ok_or_else(|| StoreError::not_found(Resource::Workload, name))?;
        find(&self.connection, &id)
    }

    pub(crate) fn orphaned_children(&self) -> Result<Vec<WorkloadId>, StoreError> {
        let mut statement = self.connection.prepare(
            "SELECT c.workload, c.parent, i.record FROM guest_children c
             JOIN workloads w ON w.id=c.workload
             LEFT JOIN instances i ON i.id=c.parent
             WHERE json_extract(w.record,'$.state.kind')='active'",
        )?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(2)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        let mut orphaned = BTreeSet::new();
        for (workload, parent) in rows {
            let ended = match parent {
                None => true,
                Some(record) => {
                    let parent: Instance = serde_json::from_str(&record)?;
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
                orphaned.insert(
                    workload
                        .parse()
                        .map_err(|_| StoreError::Corrupt("child workload"))?,
                );
            }
        }
        Ok(orphaned.into_iter().collect())
    }
}

#[cfg(test)]
mod tests;
