use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{IdempotentRequest, NodeId};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{ApiState, control::nodes as control, peer};
use crate::{
    client::route,
    cluster::{
        Grant, Info, InitRequest, Node, RecoveryCertificate, RecoveryRequest, Role, TokenRequest,
        controllers::ControllerStatus,
        peers::{Binding, ReplaceRequest},
        proxy::{FenceReceipt, FenceRequest, Ownership},
    },
    drain::{DrainRequest, Inspection as Drain, Mode},
    error::{Error, Result},
    node,
};

const RUNTIME_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) async fn cluster_controllers(
    State(state): State<ApiState>,
) -> Result<Json<ControllerStatus>, Error> {
    state.call(control::Controllers).await.map(Json)
}

pub(crate) async fn cluster_controller_remove(
    State(state): State<ApiState>,
    Path(member): Path<u64>,
) -> Result<Json<ControllerStatus>, Error> {
    state
        .call(control::RemoveController { member })
        .await
        .map(Json)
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
        match tokio::time::timeout(RUNTIME_QUERY_TIMEOUT, query).await {
            Ok(Ok(cell_p2p::LocalReply::Inspected(inspection)))
                if Some(inspection.status.peer) == info.libp2p
                    && inspection
                        .status
                        .management
                        .as_ref()
                        .is_some_and(|management| management.domain == info.id.to_string()) =>
            {
                serde_json::to_value(inspection)?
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

pub(crate) async fn node_inspect(
    State(state): State<ApiState>,
) -> Result<Json<node::Report>, Error> {
    state.call(control::Get).await.map(Json)
}

pub(crate) async fn cluster_info(State(state): State<ApiState>) -> Result<Json<Info>, Error> {
    Ok(Json(state.cluster.info((*state.root).clone()).await?))
}

pub(crate) async fn cluster_nodes(State(state): State<ApiState>) -> Result<Json<Vec<Node>>, Error> {
    let mut nodes = state.cluster.nodes((*state.root).clone()).await?;
    let losses = state.call(control::Losses).await?;
    let policies = state.call(control::Policies).await?;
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
) -> Result<Json<Drain>, Error> {
    require_drain_node(&state, node).await?;
    state.call(control::DrainStatus { node }).await.map(Json)
}

pub(crate) async fn cluster_drain(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<DrainRequest>,
) -> Result<Json<Drain>, Error> {
    require_drain_node(&state, node).await?;
    state
        .call(control::StartDrain { node, request })
        .await
        .map(Json)
}

pub(crate) async fn cluster_resume_node(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Drain>, Error> {
    require_drain_node(&state, node).await?;
    state
        .call(control::Resume { node, request })
        .await
        .map(Json)
}

pub(crate) async fn cluster_initialize(
    State(state): State<ApiState>,
    Json(request): Json<InitRequest>,
) -> Result<Json<Info>, Error> {
    let node = state.call(control::Get).await?;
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
        .route(route::NODE, get(node_inspect))
        .route(route::CLUSTER, get(cluster_info).post(cluster_initialize))
        .route(route::CLUSTER_TOKENS, post(cluster_token))
        .route(route::CLUSTER_RECOVER, post(cluster_recover))
        .route(route::CLUSTER_NODES, get(cluster_nodes))
        .route(route::CLUSTER_RELAYS, get(cluster_relays))
        .route(route::CLUSTER_PEERS, get(cluster_peers))
        .route(route::CLUSTER_NETWORKING, get(cluster_networking))
        .route(route::CLUSTER_CONTROLLERS, get(cluster_controllers))
        .route(
            "/v1/cluster/controllers/{member}/remove",
            post(cluster_controller_remove),
        )
        .route(route::CLUSTER_PEER_REPLACE, post(cluster_replace_peer))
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
