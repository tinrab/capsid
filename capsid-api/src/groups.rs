use axum::{
    Json,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest,
    access::ObjectKind,
    api::route,
    job::group::{CreateRequest, Group, Inspection, SubmitRequest},
};

use crate::{
    ApiState,
    access::{Routes, collection, record},
    control::groups as control,
};

async fn create(state: ApiState, Json(request): Json<CreateRequest>) -> Result<Json<Inspection>> {
    state
        .reply(control::Create {
            request_id: request.request_id,
            spec: request.spec,
        })
        .await
}

async fn list(state: ApiState) -> Result<Json<Vec<Group>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn submit(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<capsid_model::workload::Inspection>> {
    state
        .reply(control::Submit {
            target,
            request_id: request.request_id,
            spec: request.spec,
        })
        .await
}

async fn cancel(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Cancel { target, request }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Remove { target, request }).await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::JOB_GROUPS,
            collection(ObjectKind::JobGroup),
            get(list).post(create),
        )
        .route(route::JOB_GROUP, record(ObjectKind::JobGroup), get(inspect))
        .route(
            route::JOB_GROUP_SUBMIT,
            record(ObjectKind::JobGroup),
            post(submit),
        )
        .route(
            route::JOB_GROUP_CANCEL,
            record(ObjectKind::JobGroup),
            post(cancel),
        )
        .route(
            route::JOB_GROUP_REMOVE,
            record(ObjectKind::JobGroup),
            post(remove),
        )
}
