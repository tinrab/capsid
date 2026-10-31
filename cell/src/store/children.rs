//! Workloads a sandbox started through its local socket, within its budget.
//!
//! A child is an ordinary workload linked to its parent instance and named by
//! that parent. The budget is checked in the transaction that accepts the
//! child, so concurrent spawns cannot exceed it together.

use std::{collections::BTreeSet, io};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{
    ControllerStore, Resource, StoreError,
    workloads::{deploy_with_source, find, owner, request, revision},
};
use crate::{
    domain::{DesiredState, Instance, InstanceId, ObservedState, RequestId, WorkloadId},
    ledger::{Access, validate_name},
    workload::{Lifecycle, Placement, Source, Spec, Template, Workload},
};

#[cfg(test)]
mod tests;

pub(super) fn initialize(connection: &Connection) -> Result<(), StoreError> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS guest_children(
            workload TEXT PRIMARY KEY, parent TEXT NOT NULL, name TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS guest_children_parent ON guest_children(parent);",
    )?;
    Ok(())
}

fn denied(message: &str) -> StoreError {
    StoreError::Io(io::Error::new(
        io::ErrorKind::PermissionDenied,
        message.to_owned(),
    ))
}

/// The workload name of `parent`'s child `name`, unique across parents.
fn workload_name(parent: InstanceId, name: &str) -> String {
    let parent = parent.to_string();
    format!("{name}-{}", &parent[..8])
}

/// Current children of `parent`, by name.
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

/// Most levels of children below a sandbox started by an operator.
const MAX_DEPTH: usize = 4;

/// CPU and memory a child takes from its parent's budget: its own replicas,
/// and what each replica may give its own children.
fn charge(template: &Template, replicas: u16) -> (u32, u32) {
    let replicas = u32::from(replicas);
    let (own_cpu, own_memory) = template
        .children
        .as_ref()
        .map_or((0, 0), |own| (u32::from(own.cpu), own.memory));
    (
        (u32::from(template.resources.cpu) + own_cpu) * replicas,
        template
            .resources
            .memory
            .saturating_add(own_memory)
            .saturating_mul(replicas),
    )
}

/// How many child links lead from an operator's sandbox down to `instance`.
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
            .map_err(|_| StoreError::Conflict("invalid child parent".into()))?;
        depth += 1;
        if depth > MAX_DEPTH {
            break;
        }
    }
    Ok(depth)
}

/// Reject definition features a guest may not choose for its children.
fn check_definition(parent: &Instance, spec: &Spec) -> Result<(), StoreError> {
    let budget = parent
        .spec
        .children
        .as_ref()
        .ok_or_else(|| denied("this sandbox declares no children budget"))?;
    let Source::Image(image) = &spec.source else {
        return Err(denied("children start from an image in the budget"));
    };
    if !budget.images.contains(image) {
        return Err(denied("the children budget does not allow this image"));
    }
    if !spec.publish.is_empty()
        || !spec.mounts.is_empty()
        || !spec.workspaces.is_empty()
        || spec.private_network.is_some()
        || !spec.secret_environment.is_empty()
        || spec.http.is_some()
        || spec.autoscale.is_some()
        || spec.placement != Placement::Local
    {
        return Err(denied(
            "children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, or choose placement",
        ));
    }
    if let Some(own) = &spec.children {
        own.validate()
            .map_err(|error| StoreError::Conflict(error.to_string()))?;
        if !own.images.iter().all(|image| budget.images.contains(image)) {
            return Err(denied(
                "a child's children budget may name only its parent's images",
            ));
        }
    }
    if !parent.spec.egress.permits_child(&spec.egress) {
        return Err(denied("a child cannot reach further than its parent"));
    }
    for binding in &spec.ledgers {
        let granted = parent
            .spec
            .ledgers
            .iter()
            .find(|own| own.name == binding.name)
            .ok_or_else(|| denied("a child can bind only its parent's ledgers"))?;
        if binding.access == Access::Append && granted.access != Access::Append {
            return Err(denied(
                "a child cannot write a ledger its parent only reads",
            ));
        }
    }
    Ok(())
}

impl ControllerStore {
    /// Accept `parent`'s child from `spec` within the parent's budget. A retry
    /// with the same request ID returns the original child.
    pub(crate) fn spawn_child(
        &mut self,
        parent: &Instance,
        request_id: RequestId,
        mut spec: Spec,
    ) -> Result<(String, Workload), StoreError> {
        let name = spec.name.clone();
        validate_name(&name).map_err(|error| StoreError::Conflict(error.to_string()))?;
        check_definition(parent, &spec)?;
        // Children follow their parent: onto its runtime and isolation, and
        // onto enrolled workers when it runs on one.
        spec.template.runtime = parent.spec.runtime;
        spec.template.isolation = parent.spec.isolation;
        if parent.worker.is_some() {
            spec.placement = Placement::Cluster {
                labels: Default::default(),
            };
        }
        spec.name = workload_name(parent.id, &name);
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if request(&tx, request_id)?.is_none() {
            let budget = parent
                .spec
                .children
                .as_ref()
                .ok_or_else(|| denied("this sandbox declares no children budget"))?;
            if depth(&tx, parent.id)? >= MAX_DEPTH {
                return Err(denied("this tree of children is already four levels deep"));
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
            let (mut cpu, mut memory) = charge(&spec, spec.replicas);
            for (_, child) in &children {
                let existing = revision(&tx, child.revision)?.spec;
                let (child_cpu, child_memory) = charge(&existing, child.desired_replicas);
                cpu += child_cpu;
                memory = memory.saturating_add(child_memory);
            }
            if cpu > u32::from(budget.cpu) || memory > budget.memory {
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

    /// `parent`'s current children, by name.
    pub(crate) fn children(
        &self,
        parent: InstanceId,
    ) -> Result<Vec<(String, Workload)>, StoreError> {
        current(&self.connection, parent)
    }

    /// `parent`'s child `name`.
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

    /// Active children whose parent ended: removed, stopped, or finished. A
    /// parent whose outcome is unknown keeps its children.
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
                        .map_err(|_| StoreError::Conflict("invalid child workload".into()))?,
                );
            }
        }
        Ok(orphaned.into_iter().collect())
    }
}
