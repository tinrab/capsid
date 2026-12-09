use axum::{
    Json, Router,
    extract::Path,
    http::header,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_authority::{ControllerStatus, write_snapshot};
use capsid_cluster_protocol::{
    Binding, Grant, InitRequest, RecoveryCertificate, RecoveryRequest, ReplaceRequest,
    TokenRequest, sessions::Node,
};
use capsid_error::{Error, Result};
use capsid_identity::{ControlTransport, Info};
use capsid_model::{
    ClusterId, IdempotentRequest, NodeId,
    api::{Revocation, route},
    cluster::{Endpoint, Role},
    drain::{DrainRequest, Inspection as Drain, Mode},
    failure::LostWorker,
};
use capsid_placement::node::{self, NodeAddress};
use capsid_proxy::{FenceReceipt, FenceRequest, Ownership};
use serde::Serialize;

use crate::{ApiState, control::cluster as control, peer};

pub(crate) async fn controllers(state: ApiState) -> Result<Json<ControllerStatus>> {
    state.call(control::Controllers).await.map(Json)
}

pub(crate) async fn remove_controller(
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

    Unavailable { reason: &'static str },
}

pub(crate) async fn networking(state: ApiState) -> Result<Json<Networking>> {
    let info = state.cluster.info().await?;
    let bindings = state.cluster.peer_bindings().await?;
    let runtime = if info.libp2p.is_some() {
        Some(match state.cluster.peer_runtime(&info).await {
            Some(inspection) => PeerRuntime::Inspected(inspection),
            None => PeerRuntime::Unavailable {
                reason: "controller peer runtime unavailable or identity differs",
            },
        })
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

pub(crate) async fn peers(state: ApiState) -> Result<Json<Vec<Binding>>> {
    state.cluster.peer_bindings().await.map(Json)
}

pub(crate) async fn replace_peer(
    state: ApiState,
    Json(request): Json<ReplaceRequest>,
) -> Result<Json<Binding>> {
    state
        .cluster
        .replace_peer(request.expected, request.binding)
        .await
        .map(Json)
}

pub(crate) async fn inspect_node(state: ApiState) -> Result<Json<node::Report>> {
    state.call(control::NodeReport).await.map(Json)
}

pub(crate) async fn info(state: ApiState) -> Result<Json<Info>> {
    state.cluster.info().await.map(Json)
}

pub(crate) async fn nodes(state: ApiState) -> Result<Json<Vec<Node>>> {
    let mut nodes = state.cluster.nodes().await?;
    let losses = state.call(control::Losses).await?;
    let lost = state.call(control::LostWorkers).await?;
    let policies = state.call(control::Policies).await?;
    for node in &mut nodes {
        node.loss = losses.iter().find(|loss| loss.node == node.id).cloned();
        node.lost = lost.iter().any(|worker| worker.node == node.id);
        node.draining = policies
            .iter()
            .any(|policy| policy.node == node.id && matches!(policy.mode, Mode::Draining { .. }));
    }
    Ok(Json(nodes))
}

pub(crate) async fn require_drain_node(state: &ApiState, node: NodeId) -> Result<()> {
    if !state
        .cluster
        .nodes()
        .await?
        .iter()
        .any(|member| member.id == node && member.role == Role::Worker)
    {
        return Err(Error::not_found(
            "drain requires an enrolled worker identity",
        ));
    }
    Ok(())
}

pub(crate) async fn drain_status(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.call(control::DrainStatus { node }).await.map(Json)
}

pub(crate) async fn drain(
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

pub(crate) async fn resume_node(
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

pub(crate) async fn initialize(
    state: ApiState,
    Json(request): Json<InitRequest>,
) -> Result<Json<Info>> {
    let node = state.call(control::NodeReport).await?;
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

pub(crate) async fn token(
    state: ApiState,
    Json(request): Json<TokenRequest>,
) -> Result<Json<Grant>> {
    state
        .cluster
        .token(request.role, request.ttl_seconds)
        .await
        .map(Json)
}

pub(crate) async fn proxy_ownership(
    state: ApiState,
    Path(node): Path<NodeId>,
) -> Result<Json<Ownership>> {
    state.cluster.proxy_ownership(node).await.map(Json)
}

pub(crate) async fn fence_proxy(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<FenceRequest>,
) -> Result<Json<FenceReceipt>> {
    state.cluster.fence_proxy(node, request).await.map(Json)
}

pub(crate) async fn relays(
    state: ApiState,
) -> Result<Json<Vec<capsid_cluster_registry::relay::Inspection>>> {
    state.cluster.relays().await.map(Json)
}

pub(crate) async fn revoke(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<Revocation>> {
    state.cluster.revoke(node).await?;
    Ok(Json(Revocation { revoked: node }))
}

// Declares a worker lost: the registry refuses it from now on, and the
// controllers stop waiting for its executions and volumes.
pub(crate) async fn forget(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<IdempotentRequest>,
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

pub(crate) async fn recover(
    state: ApiState,
    Json(request): Json<RecoveryRequest>,
) -> Result<Json<RecoveryCertificate>> {
    state.cluster.recover_credentials(request).await.map(Json)
}

// A snapshot file of the authority and the cluster CA, made by the leader.
async fn snapshot(state: ApiState) -> Result<Response> {
    let source = state.call(control::Snapshot).await?;
    let bytes = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
        let control::SnapshotSource {
            header,
            root,
            identity,
            mut backup,
        } = source;
        let mut bytes = Vec::new();
        write_snapshot(&mut bytes, header, &root, &identity, &mut backup.file)?;
        Ok(bytes)
    })
    .await
    .map_err(|error| Error::internal("the snapshot writer stopped").with_source(error))??;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::PEER_DATA, get(peer::data))
        .route(route::NODE, get(inspect_node))
        .route(route::CLUSTER, get(info).post(initialize))
        .route(route::CLUSTER_TOKENS, post(token))
        .route(route::CLUSTER_RECOVER, post(recover))
        .route(route::CLUSTER_NODES, get(nodes))
        .route(route::CLUSTER_SNAPSHOTS, post(snapshot))
        .route(route::CLUSTER_RELAYS, get(relays))
        .route(route::CLUSTER_PEERS, get(peers))
        .route(route::CLUSTER_NETWORKING, get(networking))
        .route(route::CLUSTER_CONTROLLERS, get(controllers))
        .route(route::CLUSTER_CONTROLLER_REMOVE, post(remove_controller))
        .route(route::CLUSTER_PEER_REPLACE, post(replace_peer))
        .route(route::CLUSTER_NODE_DRAIN, get(drain_status).post(drain))
        .route(route::CLUSTER_NODE_RESUME, post(resume_node))
        .route(route::CLUSTER_NODE_REVOKE, post(revoke))
        .route(route::CLUSTER_NODE_FORGET, post(forget))
        .route(route::CLUSTER_NODE_PROXY_OWNERSHIP, get(proxy_ownership))
        .route(route::CLUSTER_NODE_FENCE_PROXY, post(fence_proxy))
}
