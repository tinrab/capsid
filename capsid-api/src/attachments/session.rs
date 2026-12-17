use std::time::Duration;

use axum::response::Response;
use capsid_attachment::{Channel, Operation, Target, selection::Selection};
use capsid_error::{Error, Result};
use capsid_model::{RequestId, api::EXEC_PROTOCOL};

use crate::{
    ApiState,
    attachments::{Client, Held},
    sessions::Permit,
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn attach_session(
    state: &ApiState,
    selection: Selection,
    exec: RequestId,
    offset: u64,
    client: Client,
    permit: Permit,
) -> Result<Response> {
    let exec_id = exec.to_string();
    let guest = match selection {
        Selection::Worker { target } => {
            if let Some(plan) = state.relay_plan(target.node, client.proxy).await? {
                let operation = Operation::Attach { exec_id, offset };
                return state
                    .delegate(plan, target, operation, Held::slot(permit))
                    .await;
            }

            open_session(state, target, exec_id, offset).await?
        }
        Selection::Complete { .. } => {
            return Err(Error::conflict("attachment requires a running instance"));
        }
    };
    // Socket EOF releases only the attachment. The guest retains all
    // process descriptors and drains output even without a client.
    Ok(client.relay(guest, permit, None, EXEC_PROTOCOL))
}

// Attaches to an exec session on its worker from `offset` of its output,
// once the guest has answered that it attached.
pub(crate) async fn open_session(
    state: &ApiState,
    target: Target,
    exec_id: String,
    offset: u64,
) -> Result<Channel> {
    let operation = Operation::Attach { exec_id, offset };
    let mut channel = state.cluster.attachments.open(target, operation).await?;
    let event =
        capsid_host::with_deadline(HANDSHAKE_TIMEOUT, "exec attachment", channel.read_frame())
            .await??;
    capsid_runtime::attached(event)?;
    Ok(channel)
}
