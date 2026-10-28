//! Peer bytes use the selected daemon's identity while TLS remains end to end.

use super::*;

pub(super) async fn data(
    State(state): State<ApiState>,
    Path((node, peer)): Path<(crate::domain::NodeId, cell_p2p::PeerId)>,
    mut request: axum::extract::Request,
) -> Result<Response, ApiError> {
    if request
        .headers()
        .get("upgrade")
        .is_none_or(|value| value != crate::client::PEER_DATA_UPGRADE)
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
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "peer data requires its versioned HTTP upgrade".into(),
        ));
    }
    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "streaming attachment limit reached".into(),
            )
        })?;
    let upgrade = hyper::upgrade::on(&mut request);
    state
        .cluster
        .peer_data((*state.root).clone(), node, peer, upgrade, permit)
        .await?;
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", crate::client::PEER_DATA_UPGRADE)
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}
