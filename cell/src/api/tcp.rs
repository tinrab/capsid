use std::{io, num::NonZeroU16, sync::Arc};

use axum::{
    extract::{Path, Request, State},
    response::Response,
};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};

use super::{
    Action, ApiState, GuestEndpoint, InstanceAction, TCP_PROTOCOL, attachments, switching_protocols,
};
use crate::{
    cluster::attachments::{Operation, Target},
    error::{Error, Result},
    net::{self, hop},
};

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Selection {
    Local { endpoint: GuestEndpoint },
    Remote { target: Target },
}

pub(crate) async fn attach(
    State(state): State<ApiState>,
    Path((target, port)): Path<(String, NonZeroU16)>,
    mut request: Request,
) -> Result<Response, Error> {
    if !hop::requests_upgrade(request.headers(), TCP_PROTOCOL) {
        return Err(Error::invalid(
            "TCP attachment requires a cell-tcp-v1 HTTP upgrade",
        ));
    }

    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| Error::busy("streaming attachment limit reached"))?;
    let selection: Selection = serde_json::from_value(
        state
            .call(Action::Instance(InstanceAction::TcpAttach { target, port }))
            .await?
            .0,
    )?;
    let endpoint = match selection {
        Selection::Local { endpoint } => endpoint,
        Selection::Remote { target } => {
            let proxy = attachments::accepts_proxy(request.headers());
            if !proxy {
                return Err(Error::invalid(
                    "remote TCP requires a client supporting delegated attachments",
                ));
            }

            let plan = state.relay_plan(target.node, proxy).await?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotConnected,
                    "remote TCP requires an enrolled attachment relay",
                )
            })?;
            return state
                .delegate(plan, target, Operation::Tcp { port }, Box::new(permit))
                .await;
        }
    };
    let mut guest = endpoint
        .channel
        .connect_forwarding(endpoint.attempt, port)
        .await?;
    let upgrade = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = tokio::time::timeout(attachments::UPGRADE_TIMEOUT, upgrade).await
        {
            // The guest's transport is framed, including FIN and completion
            // receipts. Keep HTTP attachment bytes on the raw side of the codec.
            let mut stream = TokioIo::new(upgraded);
            let _ = net::relay_framed(&mut stream, &mut guest).await;
        }
    });
    Ok(switching_protocols(TCP_PROTOCOL))
}
