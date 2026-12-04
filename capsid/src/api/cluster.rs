use std::time::Duration;

use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_host::StateLayout;
use capsid_identity::{ControlTransport, Info};
use capsid_model::{
    ClusterId, IdempotentRequest, NodeId,
    api::{Revocation, route},
    cluster::{Endpoint, Role},
    drain::{DrainRequest, Inspection as Drain, Mode},
    failure::{ForgetRequest, LostWorker},
};
use capsid_store::{
    ControllerStatus,
    node::{self, NodeAddress},
};
use serde::Serialize;

use super::{ApiState, control::cluster as control, peer};
use capsid_cluster as cluster;
use capsid_proxy::{FenceReceipt, FenceRequest, Ownership, relay};
use capsid_membership::peers::{Binding, ReplaceRequest};
use capsid_cluster_protocol::{Grant, InitRequest, sessions::Node, RecoveryCertificate, RecoveryRequest, TokenRequest};
use capsid_error::{Error, Result};

const RUNTIME_QUERY_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) async fn cluster_controllers(state: ApiState) -> Result<Json<ControllerStatus>> {
    state.call(control::Controllers).await.map(Json)
}

pub(crate) async fn cluster_controller_remove(
    state: ApiState,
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
    local_peer: Option<capsid_p2p::PeerId>,
    bindings: Vec<Binding>,
    runtime: Option<PeerRuntime>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum PeerRuntime {
    Inspected(Box<capsid_p2p::Inspection>),

    Unavailable {
        available: bool,
        reason: &'static str,
    },
}

pub(crate) async fn cluster_networking(state: ApiState) -> Result<Json<Networking>> {
    let info = state.cluster.info().await?;
    let bindings = state.cluster.peer_bindings().await?;
    let query = async {
        let mut socket = capsid_p2p::connect_control(
            &state.root.peer_directory(),
            &capsid_p2p::LocalRequest::Inspect,
        )
        .await?;
        capsid_p2p::receive_local::<capsid_p2p::LocalReply>(&mut socket).await
    };
    let runtime = if info.libp2p.is_some() {
        match tokio::time::timeout(RUNTIME_QUERY_TIMEOUT, query).await {
            Ok(Ok(capsid_p2p::LocalReply::Inspected(inspection)))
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
    let control_destination = capsid_cluster_protocol::control_destination(&info, info.primary()?)?;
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

pub(crate) async fn cluster_peers(state: ApiState) -> Result<Json<Vec<Binding>>> {
    Ok(Json(state.cluster.peer_bindings().await?))
}

pub(crate) async fn cluster_replace_peer(
    state: ApiState,
    Json(request): Json<ReplaceRequest>,
) -> Result<Json<Binding>> {
    Ok(Json(
        state
            .cluster
            .replace_peer(request.expected, request.binding)
            .await?,
    ))
}

pub(crate) async fn node_inspect(state: ApiState) -> Result<Json<node::Report>> {
    state.call(control::Get).await.map(Json)
}

pub(crate) async fn cluster_info(state: ApiState) -> Result<Json<Info>> {
    Ok(Json(state.cluster.info().await?))
}

pub(crate) async fn cluster_nodes(state: ApiState) -> Result<Json<Vec<Node>>> {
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
    state: ApiState,
    Path(node): Path<NodeId>,
) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.call(control::DrainStatus { node }).await.map(Json)
}

pub(crate) async fn cluster_drain(
    state: ApiState,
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
    state: ApiState,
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
    state: ApiState,
    Json(request): Json<InitRequest>,
) -> Result<Json<Info>> {
    let node = state.call(control::Get).await?;
    if let Some(config) = request.libp2p {
        state.cluster.configure_peer(config).await?;
    }

    let info = state
        .cluster
        .initialize(node.id, request.endpoint, request.control_transport)
        .await?;
    if let Some(api) = request.api_listen.or(state.api_listen) {
        state
            .call(control::RecordApi { node: node.id, api })
            .await?;
    }
    Ok(Json(info))
}

pub(crate) async fn cluster_token(
    state: ApiState,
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
    state: ApiState,
    Path(node): Path<NodeId>,
) -> Result<Json<Ownership>> {
    Ok(Json(state.cluster.proxy_ownership(node).await?))
}

pub(crate) async fn cluster_fence_proxy(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<FenceRequest>,
) -> Result<Json<FenceReceipt>> {
    Ok(Json(state.cluster.fence_proxy(node, request).await?))
}

pub(crate) async fn cluster_relays(state: ApiState) -> Result<Json<Vec<capsid_cluster_registry::relay::Inspection>>> {
    Ok(Json(state.cluster.relays().await?))
}

pub(crate) async fn cluster_revoke(
    state: ApiState,
    Path(node): Path<NodeId>,
) -> Result<Json<Revocation>> {
    state.cluster.revoke(node).await?;
    Ok(Json(Revocation { revoked: node }))
}

// Declares a worker lost: the registry refuses it from now on, and the
// controllers stop waiting for its executions and volumes.
pub(crate) async fn cluster_forget(
    state: ApiState,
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
    state: ApiState,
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
