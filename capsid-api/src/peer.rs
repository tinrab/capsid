use axum::{
    extract::{Path, Request},
    response::Response,
};
use capsid_error::{Error, Result};
use capsid_host::net::hop;
use capsid_model::{NodeId, api::PEER_DATA_PROTOCOL};
use capsid_p2p::PeerId;

use super::{ApiState, switching_protocols};

pub(crate) async fn data(
    state: ApiState,
    Path((node, peer)): Path<(NodeId, PeerId)>,
    mut request: Request,
) -> Result<Response> {
    if !hop::requests_upgrade(request.headers(), PEER_DATA_PROTOCOL) {
        return Err(Error::invalid(
            "peer data requires its versioned HTTP upgrade",
        ));
    }

    state
        .delegations
        .admit(&state.caller()?.principal, node, peer)?;
    let permit = state.session(&state.sessions, "streaming attachment")?;
    let upgrade = hyper::upgrade::on(&mut request);
    state.cluster.peer_data(node, peer, upgrade, permit).await?;
    Ok(switching_protocols(PEER_DATA_PROTOCOL))
}
