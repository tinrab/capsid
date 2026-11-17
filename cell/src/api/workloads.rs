use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use cell_model::{IdempotentRequest, JobRunId};

use super::{ApiState, control::workloads as control};
use crate::{
    autoscale::{self, queue},
    client::route,
    error::{Error, Result},
    job::{RetryRequest, Run},
    workload::{
        DeployRequest, Inspection, RevisionInspection, RollbackRequest, ScaleRequest, Workload,
    },
};

pub(crate) async fn deploy(
    State(state): State<ApiState>,
    Json(request): Json<DeployRequest>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Deploy { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Workload>>, Error> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Inspection>, Error> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<IdempotentRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Remove { target, request })
        .await
        .map(Json)
}

pub(crate) async fn revisions(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Vec<RevisionInspection>>, Error> {
    state.call(control::Revisions { target }).await.map(Json)
}

pub(crate) async fn runs(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Vec<Run>>, Error> {
    state.call(control::JobRuns { target }).await.map(Json)
}

pub(crate) async fn run(
    State(state): State<ApiState>,
    Path((target, run)): Path<(String, JobRunId)>,
) -> Result<Json<Run>, Error> {
    state.call(control::JobRun { target, run }).await.map(Json)
}

pub(crate) async fn retry(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RetryRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::JobRetry { target, request })
        .await
        .map(Json)
}

pub(crate) async fn rollback(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Rollback { target, request })
        .await
        .map(Json)
}

pub(crate) async fn scale(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ScaleRequest>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Scale { target, request })
        .await
        .map(Json)
}

pub(crate) async fn autoscale(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(mutation): Json<autoscale::Mutation>,
) -> Result<Json<Inspection>, Error> {
    state
        .call(control::Autoscale { target, mutation })
        .await
        .map(Json)
}

pub(crate) async fn queue(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<queue::State>, Error> {
    state.call(control::Queue { target }).await.map(Json)
}

pub(crate) async fn queue_mutate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(mutation): Json<queue::Mutation>,
) -> Result<Json<queue::State>, Error> {
    state
        .call(control::QueueMutate { target, mutation })
        .await
        .map(Json)
}

pub(crate) async fn queue_report(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(report): Json<queue::Report>,
) -> Result<Json<queue::State>, Error> {
    state
        .call(control::QueueReport { target, report })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::WORKLOADS, get(list).post(deploy))
        .route("/v1/workloads/{target}", get(inspect))
        .route("/v1/workloads/{target}/revisions", get(revisions))
        .route("/v1/workloads/{target}/runs", get(runs))
        .route("/v1/workloads/{target}/runs/{run}", get(run))
        .route("/v1/workloads/{target}/retry", post(retry))
        .route("/v1/workloads/{target}/rollback", post(rollback))
        .route("/v1/workloads/{target}/scale", post(scale))
        .route("/v1/workloads/{target}/autoscale", post(autoscale))
        .route(
            "/v1/workloads/{target}/autoscale/queue",
            get(queue).post(queue_mutate),
        )
        .route(
            "/v1/workloads/{target}/autoscale/queue/report",
            post(queue_report),
        )
        .route("/v1/workloads/{target}/remove", post(remove))
}
