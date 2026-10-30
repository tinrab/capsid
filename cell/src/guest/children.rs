//! A sandbox's child workloads, inspected as the operator sees them.

use std::{io, path::Path};

use cell_protocol::GuestResult;
use serde_json::{Value, json};

use super::ChildOperation;
use crate::{
    domain::Instance,
    logs::retained,
    runs::RunError,
    store::ControllerStore,
    workload::{Workload, runtime::inspect},
};

pub(super) fn execute(
    root: &Path,
    store: &mut ControllerStore,
    parent: &Instance,
    operation: &ChildOperation,
) -> Result<Value, RunError> {
    match operation {
        ChildOperation::Spawn { request, spec } => {
            let (name, workload) = store.spawn_child(parent, *request, (**spec).clone())?;
            describe(root, store, &name, workload)
        }
        ChildOperation::List => store
            .children(parent.id)?
            .into_iter()
            .map(|(name, workload)| describe(root, store, &name, workload))
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        ChildOperation::Inspect { name } => {
            let workload = store.child(parent.id, name)?;
            describe(root, store, name, workload)
        }
        ChildOperation::Logs {
            name,
            replica,
            attempt,
            serial,
            offset,
        } => {
            let workload = store.child(parent.id, name)?;
            let run = workload
                .replicas
                .iter()
                .find(|candidate| candidate.ordinal == *replica)
                .map(|candidate| candidate.run_request)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such child replica"))?;
            let instance = store
                .creation(run)?
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::NotFound, "child replica has not started")
                })?
                .instance;
            match retained(root, store, &instance, *attempt, *offset, *serial)? {
                GuestResult::Logs {
                    offset,
                    next_offset,
                    truncated,
                    bytes,
                } => Ok(json!({
                    "attempt": attempt.unwrap_or(instance.attempt),
                    "offset": offset,
                    "next_offset": next_offset,
                    "truncated": truncated,
                    "text": String::from_utf8_lossy(&bytes),
                })),
                _ => Err(io::Error::other("unexpected log reply").into()),
            }
        }
        ChildOperation::Remove { request, name } => {
            let workload = store.child(parent.id, name)?;
            let workload = store.remove_workload(&workload.id.to_string(), *request)?;
            describe(root, store, name, workload)
        }
    }
}

fn describe(
    root: &Path,
    store: &ControllerStore,
    name: &str,
    workload: Workload,
) -> Result<Value, RunError> {
    let mut value = json!(inspect(root, store, workload)?);
    value["name"] = json!(name);
    Ok(value)
}

/// Remove the children of parents that ended. Called by the leading controller.
pub(crate) fn reap(store: &mut ControllerStore) -> Result<(), RunError> {
    for workload in store.orphaned_children()? {
        store.remove_workload(&workload.to_string(), crate::domain::RequestId::new())?;
    }
    Ok(())
}
