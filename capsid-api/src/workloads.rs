use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query},
    http::HeaderMap,
    response::Response,
    routing::{get, post},
};
use capsid_attachment::selection::Purpose;
use capsid_error::Result;
use capsid_model::{
    JobRunId, Name, RequestId,
    access::ObjectKind,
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

use crate::{
    ApiState,
    access::{Routes, collection, record},
    admission,
    control::workloads as control,
    instances::CommandRead,
    kinds,
    pages::{Listed, PageQuery},
};

async fn deploy(
    state: ApiState,
    headers: HeaderMap,
    Json(mut request): Json<DeployRequest>,
) -> Result<Json<Inspection>> {
    let owner = kinds::owner(&state, &headers)?;
    let name = request.spec.template.name.to_string();
    request.spec = admission::admit(
        &state,
        Operation::Deploy,
        request.request_id,
        name,
        request.spec,
    )
    .await?;
    state.reply(control::Deploy { request, owner }).await
}

// A plan meets the hooks a deploy would, and records nothing.
async fn plan(state: ApiState, Json(mut request): Json<PlanRequest>) -> Result<Json<DeployPlan>> {
    let admitted = admission::preview(&state, Operation::Deploy, request.spec).await?;
    request.spec = admitted.spec;
    let mut plan = state.call(control::Plan { request }).await?;
    plan.admission = admitted.outcomes;
    Ok(Json(plan))
}

async fn list(state: ApiState, Query(query): Query<PageQuery>) -> Result<Listed<Workload>> {
    let after = query.after;
    state.call(control::List { after }).await.map(Listed)
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RemoveRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Remove { target, request }).await
}

async fn list_revisions(
    state: ApiState,
    Path(target): Path<String>,
) -> Result<Json<Vec<RevisionInspection>>> {
    state.reply(control::ListRevisions { target }).await
}

async fn list_runs(
    state: ApiState,
    Path(target): Path<String>,
    Query(query): Query<PageQuery>,
) -> Result<Listed<Run>> {
    let after = query.after;
    state
        .call(control::ListRuns { target, after })
        .await
        .map(Listed)
}

async fn inspect_run(
    state: ApiState,
    Path((target, run)): Path<(String, JobRunId)>,
) -> Result<Json<Run>> {
    state.reply(control::GetRun { target, run }).await
}

async fn retry(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RetryRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Retry { target, request }).await
}

async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Rollback { target, request }).await
}

async fn promote(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PromoteRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Promote { target, request }).await
}

async fn traffic(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<TrafficRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Traffic { target, request }).await
}

async fn scale(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ScaleRequest>,
) -> Result<Json<Inspection>> {
    state.reply(control::Scale { target, request }).await
}

async fn autoscale(
    state: ApiState,
    Path(target): Path<String>,
    Json(mutation): Json<autoscale::Mutation>,
) -> Result<Json<Inspection>> {
    state.reply(control::Autoscale { target, mutation }).await
}

async fn queue(state: ApiState, Path(target): Path<String>) -> Result<Json<queue::State>> {
    state.reply(control::Queue { target }).await
}

async fn queue_mutate(
    state: ApiState,
    Path(target): Path<String>,
    Json(mutation): Json<queue::Mutation>,
) -> Result<Json<queue::State>> {
    state.reply(control::QueueMutate { target, mutation }).await
}

async fn queue_report(
    state: ApiState,
    Path(target): Path<String>,
    Json(report): Json<queue::Report>,
) -> Result<Json<queue::State>> {
    state.reply(control::QueueReport { target, report }).await
}

// Runs one of the workload's declared actions in a ready replica. The caller
// needs `workload.act`, not exec on the instance: the command comes from the
// manifest.
async fn action(
    state: ApiState,
    Path((target, action)): Path<(String, Name)>,
    Json(request): Json<ActionRequest>,
) -> Result<Json<ActionStarted>> {
    let request_id = request.request_id;
    let run = state
        .call(control::StartAction {
            target,
            action,
            request,
        })
        .await?;
    let attempt = run.instance.attempt;
    let selection = state
        .attachment_target(run.instance.id.to_string(), Some(attempt), Purpose::Command)
        .await?;
    let result = state
        .guest_result(
            selection,
            request_id.to_string(),
            GuestAction::Exec {
                argv: run.action.argv.clone(),
                overrides: run.action.overrides(),
                options: Default::default(),
                initial_size: None,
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

async fn action_status(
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
    let read = CommandRead {
        id,
        offset: query.offset,
        wait: Duration::from_millis(query.wait_ms),
    };
    read.answer(
        &state,
        query.instance.to_string(),
        Some(query.attempt),
        &headers,
    )
    .await
}

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::WORKLOADS,
            collection(ObjectKind::Workload),
            get(list).post(deploy),
        )
        .route(
            route::WORKLOAD_PLANS,
            collection(ObjectKind::Workload),
            post(plan),
        )
        .route(route::WORKLOAD, record(ObjectKind::Workload), get(inspect))
        .route(
            route::WORKLOAD_REVISIONS,
            record(ObjectKind::Workload),
            get(list_revisions),
        )
        .route(
            route::WORKLOAD_RUNS,
            record(ObjectKind::Workload),
            get(list_runs),
        )
        .route(
            route::WORKLOAD_RUN,
            record(ObjectKind::Workload),
            get(inspect_run),
        )
        .route(
            route::WORKLOAD_RETRY,
            record(ObjectKind::Workload),
            post(retry),
        )
        .route(
            route::WORKLOAD_ROLLBACK,
            record(ObjectKind::Workload),
            post(rollback),
        )
        .route(
            route::WORKLOAD_PROMOTE,
            record(ObjectKind::Workload),
            post(promote),
        )
        .route(
            route::WORKLOAD_TRAFFIC,
            record(ObjectKind::Workload),
            post(traffic),
        )
        .route(
            route::WORKLOAD_SCALE,
            record(ObjectKind::Workload),
            post(scale),
        )
        .route(
            route::WORKLOAD_AUTOSCALE,
            record(ObjectKind::Workload),
            post(autoscale),
        )
        .route(
            route::WORKLOAD_QUEUE,
            record(ObjectKind::Workload),
            get(queue).post(queue_mutate),
        )
        .route(
            route::WORKLOAD_QUEUE_REPORT,
            record(ObjectKind::Workload),
            post(queue_report),
        )
        .route(
            route::WORKLOAD_REMOVE,
            record(ObjectKind::Workload),
            post(remove),
        )
        .route(
            route::WORKLOAD_ACTION,
            record(ObjectKind::Workload).act(),
            post(action),
        )
        .route(
            route::WORKLOAD_ACTION_STATUS,
            record(ObjectKind::Workload).act(),
            get(action_status),
        )
}
