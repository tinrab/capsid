//! A sandbox's child workloads, inspected as the operator sees them.

use std::path::Path;

use serde_json::{Value, json};

use super::ChildOperation;
use crate::{
    domain::Instance,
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
