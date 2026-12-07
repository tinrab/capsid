use axum::{
    Json, Router,
    extract::Path,
    routing::{get, post},
};
use capsid_error::Result;
use capsid_model::{
    IdempotentRequest, JobRunId,
    api::route,
    autoscale::{self, queue},
    job::{RetryRequest, Run},
    workload::{
        DeployPlan, DeployRequest, Inspection, PlanRequest, PromoteRequest, RevisionInspection,
        RollbackRequest, ScaleRequest, Workload,
    },
};

use crate::{ApiState, control::workloads as control};

pub(crate) async fn deploy(
    state: ApiState,
    Json(request): Json<DeployRequest>,
) -> Result<Json<Inspection>> {
    state.call(control::Deploy { request }).await.map(Json)
}

pub(crate) async fn plan(
    state: ApiState,
    Json(request): Json<PlanRequest>,
) -> Result<Json<DeployPlan>> {
    state.call(control::Plan { request }).await.map(Json)
}

pub(crate) async fn list(state: ApiState) -> Result<Json<Vec<Workload>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Inspection>> {
    state.call(control::Get { target }).await.map(Json)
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

pub(crate) async fn revisions(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Vec<RevisionInspection>>> {
    state.call(control::Revisions { target }).await.map(Json)
}

pub(crate) async fn runs(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Run>>> {
    state.call(control::JobRuns { target }).await.map(Json)
}

pub(crate) async fn run(
    state: ApiState,
    Path((target, run)): Path<(String, JobRunId)>,
) -> Result<Json<Run>> {
    state.call(control::JobRun { target, run }).await.map(Json)
}

pub(crate) async fn retry(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RetryRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::JobRetry { target, request })
        .await
        .map(Json)
}

pub(crate) async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Rollback { target, request })
        .await
        .map(Json)
}

pub(crate) async fn promote(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PromoteRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Promote { target, request })
        .await
        .map(Json)
}

pub(crate) async fn scale(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ScaleRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Scale { target, request })
        .await
        .map(Json)
}

pub(crate) async fn autoscale(
    state: ApiState,
    Path(target): Path<String>,
    Json(mutation): Json<autoscale::Mutation>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Autoscale { target, mutation })
        .await
        .map(Json)
}

pub(crate) async fn queue(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<queue::State>> {
    state.call(control::Queue { target }).await.map(Json)
}

pub(crate) async fn queue_mutate(
    state: ApiState,
    Path(target): Path<String>,
    Json(mutation): Json<queue::Mutation>,
) -> Result<Json<queue::State>> {
    state
        .call(control::QueueMutate { target, mutation })
        .await
        .map(Json)
}

pub(crate) async fn queue_report(
    state: ApiState,
    Path(target): Path<String>,
    Json(report): Json<queue::Report>,
) -> Result<Json<queue::State>> {
    state
        .call(control::QueueReport { target, report })
        .await
        .map(Json)
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::WORKLOADS, get(list).post(deploy))
        .route(route::WORKLOAD_PLANS, post(plan))
        .route(route::WORKLOAD, get(inspect))
        .route(route::WORKLOAD_REVISIONS, get(revisions))
        .route(route::WORKLOAD_RUNS, get(runs))
        .route(route::WORKLOAD_RUN, get(run))
        .route(route::WORKLOAD_RETRY, post(retry))
        .route(route::WORKLOAD_ROLLBACK, post(rollback))
        .route(route::WORKLOAD_PROMOTE, post(promote))
        .route(route::WORKLOAD_SCALE, post(scale))
        .route(route::WORKLOAD_AUTOSCALE, post(autoscale))
        .route(route::WORKLOAD_QUEUE, get(queue).post(queue_mutate))
        .route(route::WORKLOAD_QUEUE_REPORT, post(queue_report))
        .route(route::WORKLOAD_REMOVE, post(remove))
}
