use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, Valid,
    api::route,
    job::group::{CreateRequest, Group, Inspection, SubmitRequest},
};

use super::{ApiState, control::groups as control};

pub(crate) async fn create(
    state: ApiState,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Create {
            request_id: request.request_id,
            spec: Valid::create(request.spec)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Group>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn submit(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<capsid_model::workload::Inspection>> {
    state
        .call(control::Submit {
            target,
            request_id: request.request_id,
            spec: Valid::create(request.spec)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn cancel(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Cancel { target, request })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::JOB_GROUPS, get(list).post(create))
        .route(route::JOB_GROUP, get(inspect))
        .route(route::JOB_GROUP_SUBMIT, post(submit))
        .route(route::JOB_GROUP_CANCEL, post(cancel))
        .route(route::JOB_GROUP_REMOVE, post(remove))
}
