use std::{sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{ConnectInfo, Path, Query, Request, State},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::Value;

use super::{
    Action, ApiState, CopyRequest, CreateRequest, EXEC_PROTOCOL, ExecRequest, ExecSessionRequest,
    FILES_PROTOCOL, Health, InstanceAction, InstanceRequest, PeerSocket, RunRequest, StartReply,
    attachments, encode, tcp, transfer,
};
use crate::{
    api::attachments::{Client, Purpose, Selection},
    cluster::attachments::Operation,
    domain::{AttemptId, OperationId, OperationKind, RequestId},
    error::{Error, Result},
    host,
    logs::LogStream,
    publication::routing::MAX_ROUTED_ATTEMPTS,
    runtime::label,
    versions,
    worker::HISTORY_CAPACITY,
};

const COPY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn health(State(state): State<ApiState>) -> Json<Health> {
    Json(Health {
        api_version: versions::API,
        mode: state.mode,
        managed_secret_key_configured: state.secret_key_configured,
        remote_attachment_channels: state.cluster.attachments.usage().ok(),
        max_published_ports: cell_protocol::forwarding::MAX_PORTS,
        max_routed_targets: MAX_ROUTED_ATTEMPTS,
        historical_attempt_capacity: HISTORY_CAPACITY,
    })
}

pub(crate) async fn create(
    State(state): State<ApiState>,
    headers: HeaderMap,
    Json(request): Json<CreateRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Create {
            request,
            transfer: transfer(&headers)?,
        }))
        .await
}

pub(crate) async fn run_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::RunStatus {
            request_id: id,
        }))
        .await
}

pub(crate) async fn cancel_run(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::CancelRun {
            request_id: id,
        }))
        .await
}

pub(crate) async fn run(
    State(state): State<ApiState>,
    Json(request): Json<RunRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Run { request }))
        .await
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Value>, Error> {
    state.call(Action::Instance(InstanceAction::List)).await
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Get { target }))
        .await
}

pub(crate) async fn operation(
    State(state): State<ApiState>,
    Path(id): Path<OperationId>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Operation { id }))
        .await
}

pub(crate) async fn stop(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Mutate {
            target,
            request,
            kind: OperationKind::Stop,
        }))
        .await
}

pub(crate) async fn start(
    State(state): State<ApiState>,
    Path(mut target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Value>, Error> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reply: StartReply = serde_json::from_value(
            state
                .call(Action::Instance(InstanceAction::Start {
                    target,
                    request: request.clone(),
                }))
                .await?
                .0,
        )
        .map_err(|error| Error::internal("invalid start reply").with_source(error))?;
        match reply {
            StartReply::Accepted { operation } => return encode(operation).map(Json),
            StartReply::Waiting { instance } => target = instance.to_string(),
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(Error::conflict(
                "previous attempt cleanup is pending; retry the original start request",
            ));
        }

        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

pub(crate) async fn attempts(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Attempts {
            target,
            attempt: None,
        }))
        .await
}

pub(crate) async fn attempt(
    State(state): State<ApiState>,
    Path((target, attempt)): Path<(String, AttemptId)>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Attempts {
            target,
            attempt: Some(attempt),
        }))
        .await
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Value>, Error> {
    state
        .call(Action::Instance(InstanceAction::Mutate {
            target,
            request,
            kind: OperationKind::Remove,
        }))
        .await
}

pub(crate) async fn exec(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecRequest>,
) -> Result<Response, Error> {
    reject_internal(request.request_id)?;
    let selection = state
        .attachment_target(target, request.expected_attempt, Purpose::Command)
        .await?;
    state
        .guest_control(
            selection,
            request.request_id.to_string(),
            cell_protocol::GuestAction::Exec {
                argv: request.argv,
                overrides: request.overrides,
            },
            attachments::accepts_proxy(&headers),
        )
        .await
}

pub(crate) async fn exec_session(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecSessionRequest>,
) -> Result<Response, Error> {
    reject_internal(request.request_id)?;
    let selection = state
        .attachment_target(target, request.expected_attempt, Purpose::Command)
        .await?;
    state
        .guest_control(
            selection,
            request.request_id.to_string(),
            cell_protocol::GuestAction::ExecSession {
                argv: request.argv,
                overrides: request.overrides,
                options: request.options,
                initial_size: request.initial_size,
            },
            attachments::accepts_proxy(&headers),
        )
        .await
}

fn reject_internal(request: RequestId) -> Result<(), Error> {
    if request.is_internal() {
        return Err(Error::conflict(
            "request ID belongs to an automatic restart operation",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionQuery {
    attempt: Option<AttemptId>,
    #[serde(default)]
    offset: u64,
}

pub(crate) async fn session_attach(
    State(state): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path((target, id)): Path<(String, RequestId)>,
    Query(query): Query<SessionQuery>,
    mut request: Request,
) -> Result<Response, Error> {
    let client = Client::accept(&mut request, peer, EXEC_PROTOCOL, "streaming exec")?;
    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| Error::busy("streaming attachment limit reached"))?;
    let selection = state
        .attachment_target(target, query.attempt, Purpose::Command)
        .await?;
    attachments::attach_session(&state, selection, id, query.offset, client, permit).await
}

pub(crate) async fn copy_files(
    State(state): State<ApiState>,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path(target): Path<String>,
    mut request: Request,
) -> Result<Response, Error> {
    let client = Client::accept(&mut request, peer, FILES_PROTOCOL, "file copy")?;
    let permit = Arc::clone(&state.copies)
        .try_acquire_owned()
        .map_err(|_| Error::busy("file-copy concurrency limit reached"))?;
    let bytes = tokio::time::timeout(
        COPY_REQUEST_TIMEOUT,
        axum::body::to_bytes(request.into_body(), cell_protocol::MAX_FRAME_BYTES),
    )
    .await
    .map_err(|_| Error::timed_out("copy request body timed out"))?
    .map_err(|error| Error::invalid("invalid copy request body").with_source(error))?;
    let request: CopyRequest = serde_json::from_slice(&bytes)
        .map_err(|error| Error::invalid("invalid copy request").with_source(error))?;
    request
        .action
        .validate()
        .map_err(|error| Error::invalid("invalid copy request").with_source(error))?;
    attachments::open_copy(state, target, request, client, permit).await
}

pub(crate) async fn exec_status(
    State(state): State<ApiState>,
    Path((target, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<SessionQuery>,
) -> Result<Response, Error> {
    let action = cell_protocol::GuestAction::ExecStatus {
        exec_id: id.to_string(),
    };
    match state
        .attachment_target(target, query.attempt, Purpose::Command)
        .await?
    {
        Selection::Local {
            channel: Some(channel),
            attempt,
            ..
        } => {
            // A status lookup reports an unreachable guest as an unknown outcome.
            let result = tokio::task::spawn_blocking(move || {
                channel.request(attempt, label::EXEC_STATUS, action)
            })
            .await?
            .unwrap_or(cell_protocol::GuestResult::Exec {
                state: cell_protocol::ExecState::Unknown,
            });
            Ok(Json(serde_json::to_value(result)?).into_response())
        }
        Selection::Local { channel: None, .. } => {
            Ok(Json(serde_json::to_value(cell_protocol::GuestResult::Exec {
                state: cell_protocol::ExecState::Unknown,
            })?)
            .into_response())
        }
        selection => {
            state
                .guest_control(
                    selection,
                    label::EXEC_STATUS.into(),
                    action,
                    attachments::accepts_proxy(&headers),
                )
                .await
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct LogQuery {
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    serial: bool,
    attempt: Option<AttemptId>,
}

pub(crate) async fn logs(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Query(query): Query<LogQuery>,
) -> Result<Response, Error> {
    match state
        .attachment_target(
            target.clone(),
            query.attempt,
            Purpose::Logs {
                offset: query.offset,
                stream: LogStream::selected(query.serial),
            },
        )
        .await?
    {
        Selection::Complete { result } => Ok(Json(serde_json::to_value(result)?).into_response()),
        Selection::Remote { target } => {
            if attachments::accepts_proxy(&headers)
                && let Some(plan) = state
                    .cluster
                    .attachment_plan((*state.root).clone(), target.node)
                    .await?
            {
                let value = state
                    .cluster
                    .delegate_attachment(
                        (*state.root).clone(),
                        plan,
                        target,
                        Operation::Logs {
                            offset: query.offset,
                            stream: LogStream::selected(query.serial),
                        },
                        Box::new(()),
                    )
                    .await?;
                return Ok(attachments::delegated(value));
            }

            let mut channel = state
                .cluster
                .attachments
                .open(
                    target,
                    Operation::Logs {
                        offset: query.offset,
                        stream: LogStream::selected(query.serial),
                    },
                )
                .await?;
            let result: cell_protocol::GuestResult = host::with_deadline(
                Duration::from_secs(3),
                "remote log response",
                crate::cluster::attachments::result(&mut channel),
            )
            .await??;
            Ok(Json(serde_json::to_value(result)?).into_response())
        }
        Selection::Local { attempt, .. } => {
            let root = Arc::clone(&state.root);
            let result = tokio::task::spawn_blocking(move || {
                crate::logs::local(
                    &root,
                    attempt,
                    query.offset,
                    LogStream::selected(query.serial),
                )
            })
            .await??;
            Ok(Json(serde_json::to_value(result)?).into_response())
        }
    }
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route("/v1/health", get(health))
        .route("/v1/instances", post(create).get(list))
        .route("/v1/runs", post(run))
        .route("/v1/runs/{id}", get(run_status))
        .route("/v1/runs/{id}/cancel", post(cancel_run))
        .route("/v1/instances/{target}", get(inspect))
        .route("/v1/instances/{target}/stop", post(stop))
        .route("/v1/instances/{target}/start", post(start))
        .route("/v1/instances/{target}/attempts", get(attempts))
        .route("/v1/instances/{target}/attempts/{attempt}", get(attempt))
        .route("/v1/instances/{target}/remove", post(remove))
        .route("/v1/instances/{target}/exec", post(exec))
        .route("/v1/instances/{target}/files", post(copy_files))
        .route("/v1/instances/{target}/tcp/{port}", get(tcp::attach))
        .route("/v1/instances/{target}/exec-sessions", post(exec_session))
        .route(
            "/v1/instances/{target}/exec-sessions/{id}/attach",
            get(session_attach),
        )
        .route("/v1/instances/{target}/exec/{id}", get(exec_status))
        .route("/v1/instances/{target}/logs", get(logs))
        .route("/v1/operations/{id}", get(operation))
}
