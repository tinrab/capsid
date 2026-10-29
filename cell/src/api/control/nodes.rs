//! Node and controller-group inspection, drain, and resume.

use super::*;

pub(super) fn dispatch(action: Action, owners: Owners<'_>) -> Result<Value, ApiError> {
    let Owners { worker, store, .. } = owners;
    match action {
        Action::Node => encode(worker.inspect_node()?),
        Action::Controllers => encode(store.controllers()),
        Action::ControllerRemove(member) => {
            store.remove_controller(member)?;
            encode(store.controllers())
        }
        Action::NodePolicies => encode(store.node_policies()?),
        Action::NodeLosses => encode(store.worker_losses()?),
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
