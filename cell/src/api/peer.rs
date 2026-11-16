use std::sync::Arc;

use axum::{
    extract::{Path, State},
    response::Response,
};

use super::{ApiState, switching_protocols};
use crate::{
    client::PEER_DATA_UPGRADE,
    domain::NodeId,
    error::{Error, Result},
};

pub(crate) async fn data(
    State(state): State<ApiState>,
    Path((node, peer)): Path<(NodeId, cell_p2p::PeerId)>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    if request
        .headers()
        .get("upgrade")
        .is_none_or(|value| value != PEER_DATA_UPGRADE)
        || !request
            .headers()
            .get("connection")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(',')
                    .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
            })
    {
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
