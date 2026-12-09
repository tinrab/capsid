use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_attempt::private_network::Route;
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::route,
    private_network::{ConnectRequest, CreateRequest, Inspection, Network},
};

use crate::{
    ApiState,
    access::{Access, Routes, collection, record},
    control::networks as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Network>> {
    state
        .reply(control::Create {
            request_id: request.request_id,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Network>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Network>> {
    state.reply(control::Get { target }).await
}

async fn status(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Status { target }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Network>> {
    state
        .reply(control::Remove {
            target,
            request_id: request.request_id,
        })
        .await
}

async fn connect(state: ApiState, Json(request): Json<ConnectRequest>) -> Result<Json<Route>> {
    state.reply(control::Connect { request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(route::PRIVATE_CONNECT, Access::Internal, post(connect))
        .route(
            route::NETWORKS,
            collection(ObjectKind::Network),
            get(list).post(create),
        )
        .route(route::NETWORK, record(ObjectKind::Network), get(inspect))
        .route(
            route::NETWORK_STATUS,
            record(ObjectKind::Network),
            get(status),
        )
        .route(
            route::NETWORK_REMOVE,
            record(ObjectKind::Network),
            post(remove),
        )
}
