use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Action, ApiState, NodeAction, peer};
use crate::{
    cluster::{
        Grant, Info, InitRequest, Node, RecoveryCertificate, RecoveryRequest, Role, TokenRequest,
        peers::{Binding, ReplaceRequest},
        proxy::{FenceReceipt, FenceRequest, Ownership},
    },
    domain::{IdempotentRequest, NodeId},
    drain::{DrainRequest, Mode, Policy},
    error::{Error, Result},
    failure::Loss,
};

pub(crate) async fn cluster_controllers(
    State(state): State<ApiState>,
) -> Result<Json<Value>, Error> {
    state.call(Action::Node(NodeAction::Controllers)).await
}

pub(crate) async fn cluster_controller_remove(
    State(state): State<ApiState>,
    Path(member): Path<u64>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Node(NodeAction::RemoveController { member }))
        .await
}

pub(crate) async fn cluster_networking(
    State(state): State<ApiState>,
) -> Result<Json<Value>, Error> {
    let info = state.cluster.info((*state.root).clone()).await?;
    let bindings = state.cluster.peer_bindings((*state.root).clone()).await?;
    let query = async {
        let mut socket =
            cell_p2p::connect_control(&state.root.join("peer"), &cell_p2p::LocalRequest::Inspect)
                .await?;
        cell_p2p::receive_local::<cell_p2p::LocalReply>(&mut socket).await
    };
    let runtime = if info.libp2p.is_some() {
        match tokio::time::timeout(Duration::from_secs(3), query).await {
            Ok(Ok(cell_p2p::LocalReply::Ok { value }))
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

pub(crate) async fn cluster_peers(
    State(state): State<ApiState>,
) -> Result<Json<Vec<Binding>>, Error> {
    Ok(Json(
        state.cluster.peer_bindings((*state.root).clone()).await?,
    ))
}

pub(crate) async fn cluster_replace_peer(
    State(state): State<ApiState>,
    Json(request): Json<ReplaceRequest>,
) -> Result<Json<Binding>, Error> {
    Ok(Json(
        state
            .cluster
            .replace_peer((*state.root).clone(), request.expected, request.binding)
            .await?,
    ))
}

pub(crate) async fn node_inspect(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Node(NodeAction::Get)).await
}

pub(crate) async fn cluster_info(State(state): State<ApiState>) -> Result<Json<Info>, Error> {
    Ok(Json(state.cluster.info((*state.root).clone()).await?))
}

pub(crate) async fn cluster_nodes(State(state): State<ApiState>) -> Result<Json<Vec<Node>>, Error> {
    let mut nodes = state.cluster.nodes((*state.root).clone()).await?;
    let losses: Vec<Loss> =
        serde_json::from_value(state.call(Action::Node(NodeAction::Losses)).await?.0)?;
    let policies: Vec<Policy> =
        serde_json::from_value(state.call(Action::Node(NodeAction::Policies)).await?.0)?;
    for node in &mut nodes {
        node.loss = losses.iter().find(|l| l.node == node.id).cloned();
        node.draining = policies
            .iter()
            .any(|p| p.node == node.id && matches!(p.mode, Mode::Draining { .. }));
    }
    Ok(Json(nodes))
}

pub(crate) async fn require_drain_node(state: &ApiState, node: NodeId) -> Result<(), Error> {
    if !state
        .cluster
        .nodes((*state.root).clone())
        .await?
        .iter()
        .any(|n| n.id == node && n.role == Role::Worker)
    {
        return Err(Error::not_found(
            "drain requires an enrolled worker identity",
        ));
    }
    Ok(())
}

pub(crate) async fn cluster_drain_status(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
) -> Result<Json<Value>, Error> {
    require_drain_node(&state, node).await?;
    state
        .call(Action::Node(NodeAction::Drain {
            node,
            request: None,
        }))
        .await
}

pub(crate) async fn cluster_drain(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<DrainRequest>,
) -> Result<Json<Value>, Error> {
    require_drain_node(&state, node).await?;
    state
        .call(Action::Node(NodeAction::Drain {
            node,
            request: Some(request),
        }))
        .await
}

pub(crate) async fn cluster_resume_node(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    require_drain_node(&state, node).await?;
    state
        .call(Action::Node(NodeAction::Resume { node, request }))
        .await
}

pub(crate) async fn cluster_initialize(
    State(state): State<ApiState>,
    Json(request): Json<InitRequest>,
) -> Result<Json<Info>, Error> {
    let node: crate::node::Inspection =
        serde_json::from_value(state.call(Action::Node(NodeAction::Get)).await?.0)?;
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

pub(crate) async fn cluster_token(
    State(state): State<ApiState>,
    Json(request): Json<TokenRequest>,
) -> Result<Json<Grant>, Error> {
    Ok(Json(
        state
            .cluster
            .token((*state.root).clone(), request.role, request.ttl_seconds)
            .await?,
    ))
}

pub(crate) async fn cluster_proxy_ownership(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
) -> Result<Json<Ownership>, Error> {
    Ok(Json(
        state
            .cluster
            .proxy_ownership((*state.root).clone(), node)
            .await?,
    ))
}

pub(crate) async fn cluster_fence_proxy(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<FenceRequest>,
) -> Result<Json<FenceReceipt>, Error> {
    Ok(Json(
        state
            .cluster
            .fence_proxy((*state.root).clone(), node, request)
            .await?,
    ))
}

pub(crate) async fn cluster_relays(
    State(state): State<ApiState>,
) -> Result<Json<Vec<crate::cluster::proxy::relay::Inspection>>, Error> {
    Ok(Json(state.cluster.relays((*state.root).clone()).await?))
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Revocation {
    pub revoked: NodeId,
}

pub(crate) async fn cluster_revoke(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
) -> Result<Json<Revocation>, Error> {
    state.cluster.revoke((*state.root).clone(), node).await?;
    Ok(Json(Revocation { revoked: node }))
}

pub(crate) async fn cluster_recover(
    State(state): State<ApiState>,
    Json(request): Json<RecoveryRequest>,
) -> Result<Json<RecoveryCertificate>, Error> {
    Ok(Json(
        state
            .cluster
            .recover_credentials((*state.root).clone(), request)
            .await?,
    ))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/peer-data/{node}/{peer}", get(peer::data))
        .route("/v1/node", get(node_inspect))
        .route("/v1/cluster", get(cluster_info).post(cluster_initialize))
        .route("/v1/cluster/tokens", post(cluster_token))
        .route("/v1/cluster/recover", post(cluster_recover))
        .route("/v1/cluster/nodes", get(cluster_nodes))
        .route("/v1/cluster/relays", get(cluster_relays))
        .route("/v1/cluster/peers", get(cluster_peers))
        .route("/v1/cluster/networking", get(cluster_networking))
        .route("/v1/cluster/controllers", get(cluster_controllers))
        .route(
            "/v1/cluster/controllers/{member}/remove",
            post(cluster_controller_remove),
        )
        .route("/v1/cluster/peers/replace", post(cluster_replace_peer))
        .route(
            "/v1/cluster/nodes/{node}/drain",
            get(cluster_drain_status).post(cluster_drain),
        )
        .route("/v1/cluster/nodes/{node}/resume", post(cluster_resume_node))
        .route("/v1/cluster/nodes/{node}/revoke", post(cluster_revoke))
        .route(
            "/v1/cluster/nodes/{node}/proxy-ownership",
            get(cluster_proxy_ownership),
        )
        .route(
            "/v1/cluster/nodes/{node}/fence-proxy",
            post(cluster_fence_proxy),
        )
}
