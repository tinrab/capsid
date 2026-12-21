use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    access::ObjectKind,
    api::route,
    fault::{CreateRequest, Fault},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::faults as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Fault>> {
    state
        .reply(control::Create {
            request_id: request.request_id,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Fault>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Fault>> {
    state.reply(control::Inspect { target }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Fault>> {
    state.reply(control::Remove { target }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::FAULTS,
            collection(ObjectKind::Fault),
            get(list).post(create),
        )
        .route(route::FAULT, record(ObjectKind::Fault), get(inspect))
        .route(route::FAULT_REMOVE, record(ObjectKind::Fault), post(remove))
}
