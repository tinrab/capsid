use std::{fs::File, io::Seek as _};

use axum::{
    Json,
    body::Body,
    extract::Path,
    response::Response,
    routing::{get, post},
};
use capsid_authority::ControllerStatus;
use capsid_cluster_protocol::{
    Binding, Grant, InitRequest, RecoveryCertificate, RecoveryRequest, ReplaceRequest,
    TokenRequest, sessions::Node,
};
use capsid_cluster_registry::relay;
use capsid_error::{Error, Result};
use capsid_host::net;
use capsid_identity::{ControlTransport, Identity, Info};
use capsid_model::{
    ClusterId, IdempotentRequest, Name, NodeId,
    api::{Revocation, SshHostKey, route},
    cluster::{Endpoint, MarkRequest, Marks, Role},
    drain::{DrainRequest, Inspection as Drain, Mode},
    edge::{
        AllowEdge,
        addresses::{AddressInspection, PutAddressRequest, SharedAddress},
    },
    failure::{ForgetPreview, LostWorker},
    gpu::Withdrawal,
    snapshot::{Accept, Accepted},
};
use capsid_placement::node::NodeAddress;
use capsid_proxy::routes::fencing::{FenceReceipt, FenceRequest, Ownership};
use serde::Serialize;
use tokio::task;

use crate::{
    ApiState,
    access::{Access, CLUSTER_WIDE, Routes},
    control::{addresses, cluster as control, hold, ssh::HostPublicKey},
    octet_stream, peer,
};

async fn controllers(state: ApiState) -> Result<Json<ControllerStatus>> {
    state.reply(control::Controllers).await
}

async fn remove_controller(
    state: ApiState,
    Path(member): Path<u64>,
) -> Result<Json<ControllerStatus>> {
    state.reply(control::RemoveController { member }).await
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

async fn networking(state: ApiState) -> Result<Json<Networking>> {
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

async fn peers(state: ApiState) -> Result<Json<Vec<Binding>>> {
    state.cluster.peer_bindings().await.map(Json)
}

async fn replace_peer(
    state: ApiState,
    Json(request): Json<ReplaceRequest>,
) -> Result<Json<Binding>> {
    state
        .cluster
        .replace_peer(request.expected, request.binding)
        .await
        .map(Json)
}

async fn info(state: ApiState) -> Result<Json<Info>> {
    state.cluster.info().await.map(Json)
}

async fn nodes(state: ApiState) -> Result<Json<Vec<Node>>> {
    let mut nodes = state.cluster.nodes().await?;
    let losses = state.call(control::Losses).await?;
    let lost = state.call(control::LostWorkers).await?;
    let leaving = state.call(control::Leaving).await?;
    let policies = state.call(control::Policies).await?;
    for node in &mut nodes {
        node.loss = losses.iter().find(|loss| loss.node == node.id).cloned();
        node.back_by = leaving
            .iter()
            .find(|worker| worker.node == node.id)
            .map(|worker| worker.back_by);
        node.lost = lost.iter().any(|worker| worker.node == node.id);
        node.draining = policies
            .iter()
            .any(|policy| policy.node == node.id && matches!(policy.mode, Mode::Draining { .. }));
    }
    Ok(Json(nodes))
}

async fn allow_edge(state: ApiState, Json(request): Json<AllowEdge>) -> Result<Json<AllowEdge>> {
    state.reply(control::AllowEdge { request }).await
}

async fn list_addresses(state: ApiState) -> Result<Json<Vec<AddressInspection>>> {
    state.reply(addresses::List).await
}

async fn inspect_address(
    state: ApiState,
    Path(name): Path<String>,
) -> Result<Json<AddressInspection>> {
    state.reply(addresses::Get { name }).await
}

async fn put_address(
    state: ApiState,
    Path(name): Path<Name>,
    Json(wanted): Json<PutAddressRequest>,
) -> Result<Json<SharedAddress>> {
    state.reply(addresses::Put { name, wanted }).await
}

async fn remove_address(state: ApiState, Path(name): Path<String>) -> Result<Json<SharedAddress>> {
    state.reply(addresses::Remove { name }).await
}

async fn withdraw_gpu(
    state: ApiState,
    Json(withdrawal): Json<Withdrawal>,
) -> Result<Json<Withdrawal>> {
    state.reply(control::WithdrawGpu { withdrawal }).await
}

async fn require_drain_node(state: &ApiState, node: NodeId) -> Result<()> {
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

async fn drain_status(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.reply(control::DrainStatus { node }).await
}

async fn drain(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<DrainRequest>,
) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.reply(control::StartDrain { node, request }).await
}

async fn resume_node(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Drain>> {
    require_drain_node(&state, node).await?;
    state.reply(control::Resume { node, request }).await
}

async fn initialize(state: ApiState, Json(request): Json<InitRequest>) -> Result<Json<Info>> {
    if let Some(config) = request.libp2p {
        state.cluster.configure_peer(config).await?;
    }

    let info = state
        .cluster
        .open(request.endpoint, request.control_transport)
        .await?;
    let api = if request.no_api {
        None
    } else {
        request.api_listen.or(state.api_listen)
    };
    if api.is_some() || request.no_api {
        let node = Identity::load(&state.root)?.node;
        state.call(control::RecordApi { node, api }).await?;
    }
    Ok(Json(info))
}

async fn token(state: ApiState, Json(request): Json<TokenRequest>) -> Result<Json<Grant>> {
    state.cluster.token(request).await.map(Json)
}

async fn mark(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<MarkRequest>,
) -> Result<Json<Marks>> {
    state.cluster.mark(node, request).await.map(Json)
}

async fn proxy_ownership(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<Ownership>> {
    state.cluster.proxy_ownership(node).await.map(Json)
}

async fn fence_proxy(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<FenceRequest>,
) -> Result<Json<FenceReceipt>> {
    state.cluster.fence_proxy(node, request).await.map(Json)
}

async fn relays(state: ApiState) -> Result<Json<Vec<relay::Inspection>>> {
    state.cluster.relays().await.map(Json)
}

async fn ssh_host_key(state: ApiState) -> Result<Json<SshHostKey>> {
    state.reply(HostPublicKey).await
}

async fn revoke(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<Revocation>> {
    state.cluster.revoke(node).await?;
    Ok(Json(Revocation { revoked: node }))
}

async fn preview_forget(state: ApiState, Path(node): Path<NodeId>) -> Result<Json<ForgetPreview>> {
    state.reply(control::PreviewForget { node }).await
}

// Declares a worker lost: the registry refuses it from now on, and the
// controllers stop waiting for its executions and volumes.
async fn forget(
    state: ApiState,
    Path(node): Path<NodeId>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<LostWorker>> {
    state.cluster.forget(node).await?;
    state.reply(control::Forget { node, request }).await
}

async fn recover(
    state: ApiState,
    Json(request): Json<RecoveryRequest>,
) -> Result<Json<RecoveryCertificate>> {
    state.cluster.recover_credentials(request).await.map(Json)
}

// A snapshot file of the authority and the cluster CA, made by the leader.
async fn snapshot(state: ApiState) -> Result<Response> {
    let source = state.call(control::Snapshot).await?;
    let file = task::spawn_blocking(move || -> Result<File> {
        let mut file = tempfile::tempfile_in(&*state.root)?;
        source.write(&mut file)?;
        file.rewind()?;
        Ok(file)
    })
    .await
    .map_err(|error| Error::internal("the snapshot writer stopped").with_source(error))??;
    Ok(octet_stream(Body::from_stream(net::read_pieces(file))))
}

async fn accept_snapshot(state: ApiState, Json(request): Json<Accept>) -> Result<Json<Accepted>> {
    state.reply(hold::AcceptRestore { request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::PEER_DATA, Access::Internal, get(peer::data))
        .route(
            route::CLUSTER,
            Access::AuthenticatedRead(CLUSTER_WIDE),
            get(info).post(initialize),
        )
        .route(route::CLUSTER_TOKENS, CLUSTER_WIDE, post(token))
        .route(route::CLUSTER_RECOVER, Access::Internal, post(recover))
        .route(route::CLUSTER_NODES, CLUSTER_WIDE, get(nodes))
        .route(route::CLUSTER_SNAPSHOTS, CLUSTER_WIDE, post(snapshot))
        .route(
            route::CLUSTER_SNAPSHOT_ACCEPT,
            CLUSTER_WIDE,
            post(accept_snapshot),
        )
        .route(route::CLUSTER_RELAYS, CLUSTER_WIDE, get(relays))
        .route(
            route::CLUSTER_SSH_HOST_KEY,
            Access::Authenticated,
            get(ssh_host_key),
        )
        .route(route::CLUSTER_PEERS, CLUSTER_WIDE, get(peers))
        .route(route::CLUSTER_NETWORKING, CLUSTER_WIDE, get(networking))
        .route(route::CLUSTER_CONTROLLERS, CLUSTER_WIDE, get(controllers))
        .route(
            route::CLUSTER_CONTROLLER_REMOVE,
            CLUSTER_WIDE,
            post(remove_controller),
        )
        .route(
            route::CLUSTER_PEER_REPLACE,
            CLUSTER_WIDE,
            post(replace_peer),
        )
        .route(route::CLUSTER_GPUS, CLUSTER_WIDE, post(withdraw_gpu))
        .route(route::CLUSTER_EDGES, CLUSTER_WIDE, post(allow_edge))
        .route(route::CLUSTER_ADDRESSES, CLUSTER_WIDE, get(list_addresses))
        .route(
            route::CLUSTER_ADDRESS,
            CLUSTER_WIDE,
            get(inspect_address).post(put_address),
        )
        .route(
            route::CLUSTER_ADDRESS_REMOVE,
            CLUSTER_WIDE,
            post(remove_address),
        )
        .route(route::CLUSTER_NODE_MARKS, CLUSTER_WIDE, post(mark))
        .route(
            route::CLUSTER_NODE_DRAIN,
            CLUSTER_WIDE,
            get(drain_status).post(drain),
        )
        .route(route::CLUSTER_NODE_RESUME, CLUSTER_WIDE, post(resume_node))
        .route(route::CLUSTER_NODE_REVOKE, CLUSTER_WIDE, post(revoke))
        .route(
            route::CLUSTER_NODE_FORGET,
            CLUSTER_WIDE,
            get(preview_forget).post(forget),
        )
        .route(
            route::CLUSTER_NODE_PROXY_OWNERSHIP,
            CLUSTER_WIDE,
            get(proxy_ownership),
        )
        .route(
            route::CLUSTER_NODE_FENCE_PROXY,
            CLUSTER_WIDE,
            post(fence_proxy),
        )
}
