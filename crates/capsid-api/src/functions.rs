use std::{mem, time::Duration};

use axum::{
    Json,
    extract::{DefaultBodyLimit, Path},
    handler::Handler as _,
    http::StatusCode,
    routing::{get, post},
};
use capsid_core::millis;
use capsid_error::Result;
use capsid_guest_gateway::children;
use capsid_model::{
    CallId, RequestId,
    access::ObjectKind,
    admission::Operation,
    api::route,
    function::{
        Answer, AnswersRequest, Call, CancelRequest, DeployRequest, Function, Inspection, KeptPart,
        MAX_BATCH_BYTES, Part, PartRequest, RollbackRequest, ScaleRequest, SendRequest, StreamPage,
        StreamRequest, SubmitRequest, Submitted, Summary,
    },
};
use tokio::time::{Instant, timeout_at};

use crate::{
    ApiState,
    access::{Routes, callable_function, collection, function_call, record},
    admission,
    control::functions as control,
};

const STREAM_INTERVAL: Duration = Duration::from_millis(500);

// Inputs travel as base64, which adds a third, beside an ID each.
const MAX_SUBMIT_BYTES: usize = 2 * MAX_BATCH_BYTES;

async fn deploy(state: ApiState, Json(mut request): Json<DeployRequest>) -> Result<Json<Function>> {
    // A function's deploy has no request ID: deploying the same spec again
    // changes nothing.
    request.spec = admission::admit(
        &state,
        Operation::Function,
        RequestId::new(),
        request.spec.name.to_string(),
        request.spec,
    )
    .await?;
    state.reply(control::Deploy { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Summary>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Inspection>> {
    state.reply(control::Get { target }).await
}

async fn renew(state: ApiState, Path(target): Path<String>) -> Result<Json<Function>> {
    state.reply(control::Renew { target }).await
}

async fn scale(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<ScaleRequest>,
) -> Result<Json<Function>> {
    state.reply(control::Scale { target, request }).await
}

async fn rollback(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<RollbackRequest>,
) -> Result<Json<Function>> {
    state.reply(control::Rollback { target, request }).await
}

async fn remove(state: ApiState, Path(target): Path<String>) -> Result<Json<Function>> {
    state.reply(control::Remove { target }).await
}

async fn submit(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SubmitRequest>,
) -> Result<Json<Submitted>> {
    state.reply(control::Submit { target, request }).await
}

async fn answers(
    state: ApiState,
    Path(target): Path<String>,
    Json(mut request): Json<AnswersRequest>,
) -> Result<Json<Vec<Answer>>> {
    let caller = state.caller()?.clone();
    let control::Found { function, readable } =
        state.call(control::Find { caller, target }).await?;
    let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
    loop {
        let mut changes = state.commits.calls(function);
        let answers = state
            .call(control::Answers {
                function,
                request: request.clone(),
                readable: readable.clone(),
            })
            .await?;
        if !answers.is_empty() || request.calls.is_empty() || Instant::now() >= deadline {
            return Ok(Json(answers));
        }

        mem::take(&mut request.received);
        let _ = timeout_at(deadline, changes.changed()).await;
    }
}

async fn stream(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<StreamRequest>,
) -> Result<Json<StreamPage>> {
    let caller = state.caller()?.clone();
    let control::Found { function, readable } =
        state.call(control::Find { caller, target }).await?;
    let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
    loop {
        let mut changes = state.commits.calls(function);
        let step = state
            .call(control::Follow {
                function,
                request: request.clone(),
                readable: readable.clone(),
            })
            .await?;
        let page = match step {
            control::Followed::Page(page) => page,
            control::Followed::Worker(target) => {
                let left = deadline.saturating_duration_since(Instant::now());
                let request = StreamRequest {
                    wait_ms: millis(left),
                    ..request.clone()
                };
                children::read_stream(&state.cluster.attachments, target, &request).await?
            }
        };
        if !page.data.is_empty() || page.ended.is_some() || Instant::now() >= deadline {
            return Ok(Json(page));
        }

        // The worker answers at once at the end of a stream, and the call ends a
        // moment later.
        let retry = deadline.min(Instant::now() + STREAM_INTERVAL);
        let _ = timeout_at(retry, changes.changed()).await;
    }
}

async fn keep_part(
    state: ApiState,
    Path(target): Path<String>,
    Json(part): Json<Part>,
) -> Result<Json<KeptPart>> {
    let caller = state.caller()?.clone();
    state.call(control::Find { caller, target }).await?;
    state.reply(control::KeepPart { part }).await
}

async fn result_part(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<PartRequest>,
) -> Result<Json<Part>> {
    let caller = state.caller()?.clone();
    let control::Found { function, readable } =
        state.call(control::Find { caller, target }).await?;
    state
        .reply(control::ResultPart {
            function,
            request,
            readable,
        })
        .await
}

async fn cancel(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<CancelRequest>,
) -> Result<StatusCode> {
    let caller = state.caller()?.clone();
    let control::Found { function, readable } =
        state.call(control::Find { caller, target }).await?;
    state
        .call(control::Cancel {
            function,
            request,
            readable,
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn send(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<SendRequest>,
) -> Result<StatusCode> {
    let caller = state.caller()?.clone();
    let control::Found { function, readable } =
        state.call(control::Find { caller, target }).await?;
    state
        .call(control::Send {
            function,
            request,
            readable,
        })
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn inspect_call(state: ApiState, Path(call): Path<CallId>) -> Result<Json<Call>> {
    state.reply(control::GetCall { call }).await
}

pub(crate) fn routes() -> Routes {
    let function = || record(ObjectKind::Function);
    let callable = || callable_function().act();
    Routes::new()
        .route(
            route::FUNCTIONS,
            collection(ObjectKind::Function),
            get(list).post(deploy),
        )
        .route(route::FUNCTION, function(), get(inspect))
        .route(route::FUNCTION_RENEW, function(), post(renew))
        .route(route::FUNCTION_SCALE, function(), post(scale))
        .route(route::FUNCTION_ROLLBACK, function(), post(rollback))
        .route(route::FUNCTION_REMOVE, function(), post(remove))
        .route(
            route::FUNCTION_CALLS,
            callable(),
            post(submit.layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES))),
        )
        .route(route::FUNCTION_ANSWERS, callable(), post(answers))
        .route(route::FUNCTION_STREAM, callable(), post(stream))
        .route(
            route::FUNCTION_PARTS,
            callable(),
            post(keep_part.layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES))),
        )
        .route(route::FUNCTION_RESULT, callable(), post(result_part))
        .route(route::FUNCTION_CANCEL, callable(), post(cancel))
        .route(
            route::FUNCTION_MESSAGES,
            callable(),
            post(send.layer(DefaultBodyLimit::max(MAX_SUBMIT_BYTES))),
        )
        .route(route::CALL, function_call(), get(inspect_call))
}
