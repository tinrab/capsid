//! Workloads a sandbox started through its local socket, within its budget.
//!
//! A child is an ordinary workload linked to its parent instance and named by
//! that parent. The budget is checked in the transaction that accepts the
//! child, so concurrent spawns cannot exceed it together.

use std::{collections::BTreeSet, io};

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};

use super::{
    ControllerStore, Resource, StoreError,
    workloads::{deploy_with_source, find, request, revision},
};
use crate::{
    domain::{DesiredState, Instance, InstanceId, ObservedState, RequestId, WorkloadId},
    guest::egress_within,
    ledger::{Access, validate_name},
    workload::{Lifecycle, Placement, Source, Spec, Workload},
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
        || spec.children.is_some()
        || spec.placement != Placement::Local
    {
        return Err(denied(
            "children cannot publish ports, mount storage, join private networks, receive secrets, autoscale, start children, or choose placement",
        ));
    }
    if !egress_within(&spec.egress, &parent.spec.egress) {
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
        // Children follow their parent: onto enrolled workers when it runs on one.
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
            let children = current(&tx, parent.id)?;
            if children.iter().any(|(existing, _)| *existing == name) {
                return Err(StoreError::Conflict(format!("child {name} already exists")));
            }
            if children.len() >= usize::from(budget.max) {
                return Err(StoreError::QuotaExceeded(
                    "the children budget allows no more children",
                ));
            }
            let (mut cpu, mut memory) = (
                u32::from(spec.resources.cpu) * u32::from(spec.replicas),
                spec.resources
                    .memory
                    .saturating_mul(u32::from(spec.replicas)),
            );
            for (_, child) in &children {
                let revision = revision(&tx, child.revision)?;
                let replicas = u32::from(child.desired_replicas);
                cpu += u32::from(revision.spec.resources.cpu) * replicas;
                memory =
                    memory.saturating_add(revision.spec.resources.memory.saturating_mul(replicas));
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
