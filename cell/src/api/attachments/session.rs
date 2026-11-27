use std::time::Duration;

use axum::response::Response;
use cell_model::{RequestId, api::EXEC_PROTOCOL};
use tokio::sync::OwnedSemaphorePermit;

use super::{Client, Selection};
use crate::{
    api::ApiState,
    attachment::Operation,
    cluster::attachments as transport,
    error::{Error, Result},
    host,
    net::Stream,
    runtime,
};

const REMOTE_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn attach_session(
    state: &ApiState,
    selection: Selection,
    exec: RequestId,
    offset: u64,
    client: Client,
    permit: OwnedSemaphorePermit,
) -> Result<Response> {
    let exec_id = exec.to_string();
    let guest: Box<dyn Stream> = match selection {
        Selection::Remote { target } => {
            let operation = Operation::Attach { exec_id, offset };
            if let Some(plan) = state.relay_plan(target.node, client.proxy).await? {
                return state
                    .delegate(plan, target, operation, Box::new(permit))
                    .await;
            }

            let mut channel = state.cluster.attachments.open(target, operation).await?;
            let event = host::with_deadline(
                REMOTE_HANDSHAKE_TIMEOUT,
                "remote exec attachment",
                transport::read(&mut channel),
            )
            .await??;
            runtime::attached(event)?;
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
