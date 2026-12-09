use axum::{
    Json, Router,
    extract::{Path, Query},
    http::HeaderMap,
    response::Response,
    routing::{get, post},
};
use capsid_attachment::selection::Purpose;
use capsid_controller::reject_internal;
use capsid_error::Result;
use capsid_model::{
    JobRunId, Name, RequestId,
    admission::Operation,
    api::route,
    autoscale::{self, queue},
    job::{RetryRequest, Run},
    workload::{
        ActionRequest, ActionStarted, ActionStatusQuery, DeployPlan, DeployRequest, Inspection,
        PlanRequest, PromoteRequest, RemoveRequest, RevisionInspection, RollbackRequest,
        ScaleRequest, TrafficRequest, Workload,
    },
};
use capsid_protocol::GuestAction;

use crate::{ApiState, admission, control::workloads as control, instances::exec_outcome};

pub(crate) async fn deploy(
    state: ApiState,
    Json(mut request): Json<DeployRequest>,
) -> Result<Json<Inspection>> {
    let name = request.spec.template.name.clone();
    request.spec = admission::admit(
        &state,
        Operation::Deploy,
        request.request_id,
        Some(name),
        request.spec,
        true,
    )
    .await?
    .spec;
    state.call(control::Deploy { request }).await.map(Json)
}

// A plan meets the hooks a deploy would, and records nothing.
pub(crate) async fn plan(
    state: ApiState,
    Json(mut request): Json<PlanRequest>,
) -> Result<Json<DeployPlan>> {
    let admitted = admission::admit(
        &state,
        Operation::Deploy,
        RequestId::new(),
        None,
        request.spec,
        false,
    )
    .await?;
    request.spec = admitted.spec;
    let mut plan = state.call(control::Plan { request }).await?;
    plan.admission = admitted.outcomes;
    Ok(Json(plan))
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
    Json(request): Json<RemoveRequest>,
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

pub(crate) async fn traffic(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<TrafficRequest>,
) -> Result<Json<Inspection>> {
    state
        .call(control::Traffic { target, request })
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

// Runs one of the workload's declared actions in a ready replica. The caller
// needs `workload.act`, not exec on the instance: the command comes from the
// manifest.
pub(crate) async fn action(
    state: ApiState,
    Path((target, action)): Path<(String, Name)>,
    Json(request): Json<ActionRequest>,
) -> Result<Json<ActionStarted>> {
    reject_internal(request.request_id)?;
    let run = state
        .call(control::StartAction {
            target,
            action,
            ordinal: request.ordinal,
        })
        .await?;
    let attempt = run.instance.attempt;
    let selection = state
        .attachment_target(run.instance.id.to_string(), Some(attempt), Purpose::Command)
        .await?;
    let result = state
        .guest_result(
            selection,
            request.request_id.to_string(),
            GuestAction::Exec {
                argv: run.action.argv.clone(),
                overrides: run.action.overrides(),
            },
        )
        .await?;
    Ok(Json(ActionStarted {
        ordinal: run.ordinal,
        instance: run.instance.id,
        attempt,
        result,
    }))
}

pub(crate) async fn action_status(
    state: ApiState,
    Path((target, _action, id)): Path<(String, Name, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<ActionStatusQuery>,
) -> Result<Response> {
    state
        .call(control::CheckActionInstance {
            target,
            instance: query.instance,
        })
        .await?;
    exec_outcome(
        &state,
        query.instance.to_string(),
        id,
        Some(query.attempt),
        query.wait_ms,
        &headers,
    )
    .await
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
        .route(route::WORKLOAD_TRAFFIC, post(traffic))
        .route(route::WORKLOAD_SCALE, post(scale))
        .route(route::WORKLOAD_AUTOSCALE, post(autoscale))
        .route(route::WORKLOAD_QUEUE, get(queue).post(queue_mutate))
        .route(route::WORKLOAD_QUEUE_REPORT, post(queue_report))
        .route(route::WORKLOAD_REMOVE, post(remove))
        .route(route::WORKLOAD_ACTION, post(action))
        .route(route::WORKLOAD_ACTION_STATUS, get(action_status))
}
