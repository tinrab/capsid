use serde_json::Value;

use super::Owners;
use crate::{
    api::{Action, encode},
    cluster::controllers,
    error::Result,
    host,
};

pub(crate) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value> {
    let Owners {
        root,
        worker,
        store,
        ..
    } = owners;
    match action {
        Action::Node => encode(worker.inspect_node()?),
        Action::Controllers => encode(store.controllers()),
        Action::ControllerRemove(member) => {
            controllers::remove(root, store, member)?;
            encode(store.controllers())
        }
        Action::NodePolicies => encode(store.list_node_policies()?),
        Action::NodeLosses => encode(store.list_worker_losses()?),
        Action::NodeDrain(node, Some(request)) => {
            encode(store.drain_node(node, request, host::unix_millis()?)?)
        }
        Action::NodeDrain(node, None) => encode(store.node_drain(node, host::unix_millis()?)?),
        Action::NodeResume(node, request) => {
            encode(store.resume_node(node, request.request_id, host::unix_millis()?)?)
        }
        _ => unreachable!("action routed to the wrong resource handler"),
    }
}
