use std::sync::Arc;

use axum::{
    extract::{Path, State},
    response::Response,
};
use cell_model::NodeId;

use super::{ApiState, switching_protocols};
use crate::{
    client::PEER_DATA_UPGRADE,
    error::{Error, Result},
    net::hop,
};

pub(crate) async fn data(
    State(state): State<ApiState>,
    Path((node, peer)): Path<(NodeId, cell_p2p::PeerId)>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    if !hop::requests_upgrade(request.headers(), PEER_DATA_UPGRADE) {
        return Err(Error::invalid(
            "peer data requires its versioned HTTP upgrade",
        ));
    }

    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| Error::busy("streaming attachment limit reached"))?;
    let upgrade = hyper::upgrade::on(&mut request);
    state
        .cluster
        .peer_data((*state.root).clone(), node, peer, upgrade, permit)
        .await?;
    Ok(switching_protocols(PEER_DATA_UPGRADE))
}
