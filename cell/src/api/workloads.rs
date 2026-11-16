use axum::{
    Json, Router,
    extract::{Path, State},
    routing::{get, post},
};
use serde_json::Value;

use super::{Action, ApiState, WorkloadAction};
use crate::{
    autoscale::queue::Report,
    domain::JobRunId,
    error::{Error, Result},
    job::RetryRequest,
    workload::{DeployRequest, RollbackRequest, ScaleRequest},
};

pub(crate) async fn deploy(
    State(state): State<ApiState>,
    Json(request): Json<DeployRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Deploy { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Workload(WorkloadAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Get { target }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::domain::IdempotentRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Remove { target, request }))
        .await
}

pub(crate) async fn revisions(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Revisions { target }))
        .await
}

pub(crate) async fn runs(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::JobRuns { target }))
        .await
}

pub(crate) async fn run(
    State(state): State<ApiState>,
    Path((target, run)): Path<(String, JobRunId)>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::JobRun { target, run }))
        .await
}

pub(crate) async fn retry(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RetryRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::JobRetry {
            target,
            request,
        }))
        .await
}

pub(crate) async fn rollback(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Rollback {
            target,
            request,
        }))
        .await
}

pub(crate) async fn scale(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<ScaleRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Scale { target, request }))
        .await
}

pub(crate) async fn autoscale(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::autoscale::Mutation>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Autoscale {
            target,
            mutation: request,
        }))
        .await
}

pub(crate) async fn queue(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::Queue { target }))
        .await
}

pub(crate) async fn queue_mutate(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::autoscale::queue::Mutation>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::QueueMutate {
            target,
            mutation: request,
        }))
        .await
}

pub(crate) async fn queue_report(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(report): Json<Report>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Workload(WorkloadAction::QueueReport {
            target,
            report,
        }))
        .await
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/workloads", get(list).post(deploy))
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
