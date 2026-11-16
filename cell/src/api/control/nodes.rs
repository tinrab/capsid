use serde_json::Value;

use super::Owners;
use crate::{
    api::{NodeAction, encode},
    cluster::controllers,
    error::Result,
    host,
};

pub(crate) fn dispatch(action: NodeAction, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        NodeAction::Get => encode(worker.inspect_node()?),
        NodeAction::Controllers => encode(store.controllers()),
        NodeAction::RemoveController { member } => {
            controllers::remove(root, store, member)?;
            encode(store.controllers())
        }
        NodeAction::Policies => encode(store.list_node_policies()?),
        NodeAction::Losses => encode(store.list_worker_losses()?),
        NodeAction::Drain {
            node,
            request: Some(request),
        } => encode(store.drain_node(node, request, host::unix_millis()?)?),
        NodeAction::Drain {
            node,
            request: None,
        } => encode(store.node_drain(node, host::unix_millis()?)?),
        NodeAction::Resume { node, request } => {
            encode(store.resume_node(node, request.request_id, host::unix_millis()?)?)
        }
    }
}
