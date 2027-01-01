use std::num::NonZeroU16;

use axum::{
    extract::{Path, Request},
    response::Response,
};
use capsid_attachment::{Operation, direct::Held};
use capsid_error::{Error, Result};
use capsid_host::net::{self, hop};
use capsid_model::api::TCP_PROTOCOL;
use hyper::upgrade;
use hyper_util::rt::TokioIo;
use tokio::time;

use crate::{ApiState, attachments, control::instances::TcpAttach};

pub(crate) async fn attach(
    state: ApiState,
    Path((target, port)): Path<(String, NonZeroU16)>,
    mut request: Request,
) -> Result<Response> {
    if !hop::requests_upgrade(request.headers(), TCP_PROTOCOL) {
        return Err(Error::invalid(
            "TCP attachment requires a capsid-tcp-v1 HTTP upgrade",
        ));
    }

    let permit = state.session(&state.session_permits, "streaming attachment")?;
    let target = state.awake(&target).await?.id.to_string();
    let target = state.call(TcpAttach { target }).await?;
    let operation = Operation::Tcp { port };
    let proxy = attachments::accepts_proxy(request.headers());
    if let Some(plan) = state.relay_plan(target.node, proxy).await? {
        return state
            .delegate(plan, target, operation, Held::slot(permit))
            .await;
    }

    let mut guest = state.cluster.attachments.open(target, operation).await?;
    let upgrade = upgrade::on(&mut request);
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = time::timeout(attachments::UPGRADE_TIMEOUT, upgrade).await {
            let mut stream = TokioIo::new(upgraded);
            let _ = net::relay(&mut stream, &mut guest).await;
        }
    });
    Ok(net::switching_protocols(TCP_PROTOCOL))
}
