use std::time::Duration;

use axum::response::Response;
use capsid_client::Stream;
use capsid_model::{RequestId, api::EXEC_PROTOCOL};

use super::{Client, Held};
use capsid_attachment::selection::Selection;
use crate::api::{ApiState, sessions::Permit};
use capsid_attachment::{self as attachment, Operation};
use capsid_error::{Error, Result};

const REMOTE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn attach_session(
    state: &ApiState,
    selection: Selection,
    exec: RequestId,
    offset: u64,
    client: Client,
    permit: Permit,
) -> Result<Response> {
    let exec_id = exec.to_string();
    let guest: Box<dyn Stream> = match selection {
        Selection::Remote { target } => {
            let operation = Operation::Attach { exec_id, offset };
            if let Some(plan) = state.relay_plan(target.node, client.proxy).await? {
                return state
                    .delegate(plan, target, operation, Held::slot(permit))
                    .await;
            }

            let mut channel = state.cluster.attachments.open(target, operation).await?;
            let event = capsid_host::with_deadline(
                REMOTE_HANDSHAKE_TIMEOUT,
                "remote exec attachment",
                attachment::read(&mut channel),
            )
            .await??;
            capsid_vmm::attached(event)?;
            Box::new(channel)
        }
        Selection::Local {
            channel: Some(channel),
            attempt,
            running: true,
        } => Box::new(channel.attach_session(attempt, exec_id, offset).await?),
        Selection::Local { .. } | Selection::Complete { .. } => {
            return Err(Error::conflict("attachment requires a running instance"));
        }
    };
    // Socket EOF releases only the attachment. The guest retains all
    // process descriptors and drains output even without a client.
    Ok(client.relay(guest, permit, None, EXEC_PROTOCOL))
}
