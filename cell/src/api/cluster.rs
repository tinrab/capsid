use std::time::Duration;

use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_host::StateLayout;
use cell_identity::{ControlTransport, Info};
use cell_model::{
    ClusterId, IdempotentRequest, NodeId,
    api::{Revocation, route},
    cluster::{Endpoint, Role},
    drain::{DrainRequest, Inspection as Drain, Mode},
    failure::{ForgetRequest, LostWorker},
};
use cell_store::{
    ControllerStatus,
    node::{self, NodeAddress},
};
use serde::Serialize;

use super::{ApiState, control::cluster as control, peer};
use crate::{
    cluster::{
        self, Grant, InitRequest, Node, RecoveryCertificate, RecoveryRequest, TokenRequest,
        peers::{Binding, ReplaceRequest},
        proxy::{FenceReceipt, FenceRequest, Ownership, relay},
    },
    error::{Error, Result},
};

const RUNTIME_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) async fn cluster_controllers(
    State(state): State<ApiState>,
) -> Result<Json<ControllerStatus>> {
    state.call(control::Controllers).await.map(Json)
}

pub(crate) async fn cluster_controller_remove(
    State(state): State<ApiState>,
    Path(member): Path<u64>,
) -> Result<Json<ControllerStatus>> {
    state
        .call(control::RemoveController { member })
        .await
        .map(Json)
}

#[derive(Serialize)]
pub(crate) struct Networking {
    role: Role,
    cluster: ClusterId,
    control_transport: ControlTransport,
    control_destination: NodeAddress,
    controllers: Vec<Endpoint>,
    local_peer: Option<cell_p2p::PeerId>,
    bindings: Vec<Binding>,
    runtime: Option<PeerRuntime>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum PeerRuntime {
    Inspected(Box<cell_p2p::Inspection>),

    Unavailable {
        available: bool,
        reason: &'static str,
    },
}

pub(crate) async fn cluster_networking(State(state): State<ApiState>) -> Result<Json<Networking>> {
    let info = state.cluster.info().await?;
    let bindings = state.cluster.peer_bindings().await?;
    let query = async {
        let mut socket = cell_p2p::connect_control(
            &state.root.peer_directory(),
            &cell_p2p::LocalRequest::Inspect,
        )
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
                Some(PeerRuntime::Inspected(inspection))
            }
            _ => Some(PeerRuntime::Unavailable {
                available: false,
                reason: "controller peer runtime unavailable or identity differs",
            }),
        }
    } else {
        None
    };
    let control_destination = cluster::control_destination(&info, info.primary()?)?;
    Ok(Json(Networking {
        role: Role::Controller,
        cluster: info.id,
        control_transport: info.control_transport,
        control_destination,
        controllers: info.controllers,
        local_peer: info.libp2p,
        bindings,
        runtime,
    }))
}

pub(crate) async fn cluster_peers(State(state): State<ApiState>) -> Result<Json<Vec<Binding>>> {
    Ok(Json(state.cluster.peer_bindings().await?))
}

pub(crate) async fn cluster_replace_peer(
    State(state): State<ApiState>,
    Json(request): Json<ReplaceRequest>,
) -> Result<Json<Binding>> {
    Ok(Json(
        state
            .cluster
            .replace_peer(request.expected, request.binding)
            .await?,
    ))
}

pub(crate) async fn node_inspect(State(state): State<ApiState>) -> Result<Json<node::Report>> {
    state.call(control::Get).await.map(Json)
}

pub(crate) async fn cluster_info(State(state): State<ApiState>) -> Result<Json<Info>> {
    Ok(Json(state.cluster.info().await?))
}

pub(crate) async fn cluster_nodes(State(state): State<ApiState>) -> Result<Json<Vec<Node>>> {
    let mut nodes = state.cluster.nodes().await?;
    let losses = state.call(control::Losses).await?;
    let lost = state.call(control::LostWorkers).await?;
    let policies = state.call(control::Policies).await?;
    for node in &mut nodes {
        node.loss = losses.iter().find(|l| l.node == node.id).cloned();
        node.lost = lost.iter().any(|worker| worker.node == node.id);
        node.draining = policies
            .iter()
            .any(|p| p.node == node.id && matches!(p.mode, Mode::Draining { .. }));
    }
    Ok(Json(nodes))
}

pub(crate) async fn require_drain_node(state: &ApiState, node: NodeId) -> Result<()> {
    if !state
        .cluster
        .nodes()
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
) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.call(control::DrainStatus { node }).await.map(Json)
}

pub(crate) async fn cluster_drain(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<DrainRequest>,
) -> Result<Json<Drain>> {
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
) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state
        .call(control::Resume { node, request })
        .await
        .map(Json)
}

pub(crate) async fn cluster_initialize(
    State(state): State<ApiState>,
    Json(request): Json<InitRequest>,
) -> Result<Json<Info>> {
    let node = state.call(control::Get).await?;
    if let Some(config) = request.libp2p {
        state.cluster.configure_peer(config).await?;
    }
    Ok(Json(
        state
            .cluster
            .initialize(node.id, request.endpoint, request.control_transport)
            .await?,
    ))
}

pub(crate) async fn cluster_token(
    State(state): State<ApiState>,
    Json(request): Json<TokenRequest>,
) -> Result<Json<Grant>> {
    Ok(Json(
        state
            .cluster
            .token(request.role, request.ttl_seconds)
            .await?,
    ))
}

pub(crate) async fn cluster_proxy_ownership(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
) -> Result<Json<Ownership>> {
    Ok(Json(state.cluster.proxy_ownership(node).await?))
}

pub(crate) async fn cluster_fence_proxy(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<FenceRequest>,
) -> Result<Json<FenceReceipt>> {
    Ok(Json(state.cluster.fence_proxy(node, request).await?))
}

pub(crate) async fn cluster_relays(
    State(state): State<ApiState>,
) -> Result<Json<Vec<relay::Inspection>>> {
    Ok(Json(state.cluster.relays().await?))
}

pub(crate) async fn cluster_revoke(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
) -> Result<Json<Revocation>> {
    state.cluster.revoke(node).await?;
    Ok(Json(Revocation { revoked: node }))
}

// Declares a worker lost: the registry refuses it from now on, and the
// controllers stop waiting for its executions and volumes.
pub(crate) async fn cluster_forget(
    State(state): State<ApiState>,
    Path(node): Path<NodeId>,
    Json(request): Json<ForgetRequest>,
) -> Result<Json<LostWorker>> {
    state.cluster.forget(node).await?;
    state
        .call(control::Forget {
            node,
            request_id: request.request_id,
        })
        .await
        .map(Json)
}

pub(crate) async fn cluster_recover(
    State(state): State<ApiState>,
    Json(request): Json<RecoveryRequest>,
) -> Result<Json<RecoveryCertificate>> {
    Ok(Json(state.cluster.recover_credentials(request).await?))
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PEER_DATA, get(peer::data))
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
            route::CLUSTER_CONTROLLER_REMOVE,
            post(cluster_controller_remove),
        )
        .route(route::CLUSTER_PEER_REPLACE, post(cluster_replace_peer))
        .route(
            route::CLUSTER_NODE_DRAIN,
            get(cluster_drain_status).post(cluster_drain),
        )
        .route(route::CLUSTER_NODE_RESUME, post(cluster_resume_node))
        .route(route::CLUSTER_NODE_REVOKE, post(cluster_revoke))
        .route(route::CLUSTER_NODE_FORGET, post(cluster_forget))
        .route(
            route::CLUSTER_NODE_PROXY_OWNERSHIP,
            get(cluster_proxy_ownership),
        )
        .route(route::CLUSTER_NODE_FENCE_PROXY, post(cluster_fence_proxy))
}
