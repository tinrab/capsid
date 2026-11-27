use std::sync::Arc;

use axum::{
    extract::{Path, State},
    response::Response,
};
use cell_host::net::hop;
use cell_model::{NodeId, api::PEER_DATA_PROTOCOL};

use super::{ApiState, switching_protocols};
use crate::error::{Error, Result};

pub(crate) async fn data(
    State(state): State<ApiState>,
    Path((node, peer)): Path<(NodeId, cell_p2p::PeerId)>,
    mut request: axum::extract::Request,
) -> Result<Response> {
    if !hop::requests_upgrade(request.headers(), PEER_DATA_PROTOCOL) {
        return Err(Error::invalid(
            "peer data requires its versioned HTTP upgrade",
        ));
    }

    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| Error::busy("streaming attachment limit reached"))?;
    let upgrade = hyper::upgrade::on(&mut request);
    state.cluster.peer_data(node, peer, upgrade, permit).await?;
    Ok(switching_protocols(PEER_DATA_PROTOCOL))
}
