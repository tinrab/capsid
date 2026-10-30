//! HTTP handlers for cluster.

use super::*;

pub(super) async fn cluster_controllers(
    State(state): State<ApiState>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Controllers).await
}

pub(super) async fn cluster_controller_remove(
    State(state): State<ApiState>,
    Path(member): Path<u64>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::ControllerRemove(member)).await
}

pub(super) async fn cluster_networking(
    State(state): State<ApiState>,
) -> Result<Json<Value>, ApiError> {
    let info = state.cluster.info((*state.root).clone()).await?;
    let bindings = state.cluster.peer_bindings((*state.root).clone()).await?;
    let query = async {
        let mut socket = cell_p2p::local::connect_priority(
            &state.root.join("peer"),
            &cell_p2p::local::Request::Inspect,
        )
        .await?;
        cell_p2p::local::receive::<cell_p2p::local::Reply>(&mut socket).await
    };
    let runtime = if info.libp2p.is_some() {
        match tokio::time::timeout(Duration::from_secs(3), query).await {
            Ok(Ok(cell_p2p::local::Reply::Ok { value }))
                if value["status"]["peer"] == serde_json::json!(info.libp2p)
                    && value["status"]["management"]["domain"]
                        == serde_json::json!(info.id.to_string()) =>
            {
                value
            }
            _ => {
                serde_json::json!({"available": false, "reason": "controller peer runtime unavailable or identity differs"})
            }
        }
    } else {
        Value::Null
    };
    Ok(Json(
        serde_json::json!({"role": "controller", "cluster": info.id,
        "control_transport": info.control_transport, "control_destination": info.control_destination(info.primary()?)?, "controllers": info.controllers,
        "local_peer": info.libp2p, "bindings": bindings, "runtime": runtime}),
    ))
}

pub(super) async fn cluster_peers(
    State(state): State<ApiState>,
) -> Result<Json<Vec<crate::cluster::peers::Binding>>, ApiError> {
    Ok(Json(
        state.cluster.peer_bindings((*state.root).clone()).await?,
    ))
}

pub(super) async fn cluster_replace_peer(
    State(state): State<ApiState>,
    Json(request): Json<crate::cluster::peers::ReplaceRequest>,
) -> Result<Json<crate::cluster::peers::Binding>, ApiError> {
    Ok(Json(
        state
            .cluster
            .replace_peer((*state.root).clone(), request.expected, request.binding)
            .await?,
    ))
}

pub(super) async fn node_inspect(State(state): State<ApiState>) -> Result<Json<Value>, ApiError> {
    state.call(Action::Node).await
}

pub(super) async fn cluster_info(
    State(state): State<ApiState>,
) -> Result<Json<crate::cluster::Info>, ApiError> {
    Ok(Json(state.cluster.info((*state.root).clone()).await?))
}

pub(super) async fn cluster_nodes(
    State(state): State<ApiState>,
) -> Result<Json<Vec<crate::cluster::Node>>, ApiError> {
    let mut nodes = state.cluster.nodes((*state.root).clone()).await?;
    let losses: Vec<crate::failure::Loss> =
        serde_json::from_value(state.call(Action::NodeLosses).await?.0)
            .map_err(io::Error::other)?;
    let policies: Vec<crate::drain::Policy> =
        serde_json::from_value(state.call(Action::NodePolicies).await?.0)
            .map_err(io::Error::other)?;
    for node in &mut nodes {
        node.loss = losses.iter().find(|l| l.node == node.id).cloned();
        node.draining = policies
            .iter()
            .any(|p| p.node == node.id && matches!(p.mode, crate::drain::Mode::Draining { .. }));
    }
    Ok(Json(nodes))
}

pub(super) async fn require_drain_node(
    state: &ApiState,
    node: crate::domain::NodeId,
) -> Result<(), ApiError> {
    if !state
        .cluster
        .nodes((*state.root).clone())
        .await?
        .iter()
        .any(|n| n.id == node && n.role == crate::cluster::Role::Worker)
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "drain requires an enrolled worker identity".into(),
        ));
    }
    Ok(())
}

pub(super) async fn cluster_drain_status(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
) -> Result<Json<Value>, ApiError> {
    require_drain_node(&state, node).await?;
    state.call(Action::NodeDrain(node, None)).await
}
pub(super) async fn cluster_drain(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
    Json(request): Json<crate::drain::DrainRequest>,
) -> Result<Json<Value>, ApiError> {
    require_drain_node(&state, node).await?;
    state.call(Action::NodeDrain(node, Some(request))).await
}
pub(super) async fn cluster_resume_node(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
    Json(request): Json<crate::drain::ResumeRequest>,
) -> Result<Json<Value>, ApiError> {
    require_drain_node(&state, node).await?;
    state.call(Action::NodeResume(node, request)).await
}

pub(super) async fn cluster_initialize(
    State(state): State<ApiState>,
    Json(request): Json<crate::cluster::InitRequest>,
) -> Result<Json<crate::cluster::Info>, ApiError> {
    let node: crate::node::Inspection =
        serde_json::from_value(state.call(Action::Node).await?.0).map_err(io::Error::other)?;
    if let Some(config) = request.libp2p {
        state
            .cluster
            .configure_peer((*state.root).clone(), config)
            .await?;
    }
    Ok(Json(
        state
            .cluster
            .initialize(
                &state.root,
                node.id,
                request.endpoint,
                request.control_transport,
            )
            .await?,
    ))
}

pub(super) async fn cluster_token(
    State(state): State<ApiState>,
    Json(request): Json<crate::cluster::TokenRequest>,
) -> Result<Json<crate::cluster::Grant>, ApiError> {
    Ok(Json(
        state
            .cluster
            .token((*state.root).clone(), request.role, request.ttl_seconds)
            .await?,
    ))
}

pub(super) async fn cluster_proxy_ownership(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
) -> Result<Json<crate::cluster::proxy::Ownership>, ApiError> {
    Ok(Json(
        state
            .cluster
            .proxy_ownership((*state.root).clone(), node)
            .await?,
    ))
}

pub(super) async fn cluster_fence_proxy(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
    Json(request): Json<crate::cluster::proxy::FenceRequest>,
) -> Result<Json<crate::cluster::proxy::FenceReceipt>, ApiError> {
    Ok(Json(
        state
            .cluster
            .fence_proxy((*state.root).clone(), node, request)
            .await?,
    ))
}

pub(super) async fn cluster_relays(
    State(state): State<ApiState>,
) -> Result<Json<Vec<crate::cluster::proxy::relay::Inspection>>, ApiError> {
    Ok(Json(state.cluster.relays((*state.root).clone()).await?))
}

pub(super) async fn cluster_revoke(
    State(state): State<ApiState>,
    Path(node): Path<crate::domain::NodeId>,
) -> Result<Json<Value>, ApiError> {
    state.cluster.revoke((*state.root).clone(), node).await?;
    Ok(Json(serde_json::json!({"revoked":node})))
}

pub(super) async fn cluster_recover(
    State(state): State<ApiState>,
    Json(request): Json<crate::cluster::RecoveryRequest>,
) -> Result<Json<crate::cluster::RecoveryCertificate>, ApiError> {
    Ok(Json(
        state
            .cluster
            .recover_credentials((*state.root).clone(), request)
            .await?,
    ))
}
