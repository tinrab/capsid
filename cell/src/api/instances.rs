use std::{fs, io, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{ConnectInfo, Path, Query, Request, State},
    http::{HeaderMap, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use cell_host::StateLayout;
use cell_model::{
    Attempt, AttemptId, Instance, Operation, OperationId, OperationKind, RequestId,
    api::{
        CopyRequest, CreateRequest, Creation, EXEC_PROTOCOL, ExecRequest, ExecSessionRequest,
        FILES_PROTOCOL, InstanceRequest, RunRequest, VERSION, route,
    },
    bundle::Mount,
    logs::LogStream,
    publication::MAX_ROUTED_ATTEMPTS,
    run::{MAX_RESULT_BYTES, RunIntent, RunResponse},
};
use cell_store::worker::HISTORY_CAPACITY;
use cell_vmm::label;
use serde::Deserialize;

use super::{
    ApiState, Health, PeerSocket, attachments,
    control::instances::{self as control, StartReply},
    tcp, transfer,
};
use crate::{
    api::attachments::{Client, Purpose, Selection},
    attachment::{self, Operation as AttachmentOperation, Target},
    bundle,
    error::{Error, Result},
    logs,
};

const START_REDIRECT_TIMEOUT: Duration = Duration::from_secs(10);

const START_RETRY_INTERVAL: Duration = Duration::from_millis(50);

const REMOTE_LOG_TIMEOUT: Duration = Duration::from_secs(3);

const COPY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// A status request with `wait_ms` asks the guest again at this interval until
// the command exits, so a waiting client sends one request instead of many.
const STATUS_INTERVAL: Duration = Duration::from_millis(20);

const MAX_STATUS_WAIT: Duration = Duration::from_secs(10);

pub(crate) async fn health(State(state): State<ApiState>) -> Json<Health> {
    Json(Health {
        api_version: VERSION,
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
) -> Result<Json<Creation>> {
    state
        .call(control::Create {
            request,
            transfer: transfer(&headers)?,
        })
        .await
        .map(Json)
}

pub(crate) async fn run_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<RunResponse>> {
    state
        .call(control::RunStatus { request_id: id })
        .await
        .map(Json)
}

pub(crate) async fn cancel_run(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<RunIntent>> {
    state
        .call(control::CancelRun { request_id: id })
        .await
        .map(Json)
}

pub(crate) async fn run(
    State(state): State<ApiState>,
    Json(request): Json<RunRequest>,
) -> Result<Json<RunResponse>> {
    state.call(control::Run { request }).await.map(Json)
}

pub(crate) async fn list(State(state): State<ApiState>) -> Result<Json<Vec<Instance>>> {
    state.call(control::List).await.map(Json)
}

pub(crate) async fn inspect(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Instance>> {
    state.call(control::Get { target }).await.map(Json)
}

pub(crate) async fn operation(
    State(state): State<ApiState>,
    Path(id): Path<OperationId>,
) -> Result<Json<Operation>> {
    state.call(control::GetOperation { id }).await.map(Json)
}

pub(crate) async fn stop(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state
        .call(control::Mutate {
            target,
            request,
            kind: OperationKind::Stop,
        })
        .await
        .map(Json)
}

pub(crate) async fn start(
    State(state): State<ApiState>,
    Path(mut target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    let deadline = tokio::time::Instant::now() + START_REDIRECT_TIMEOUT;
    loop {
        let reply = state
            .call(control::Start {
                target,
                request: request.clone(),
            })
            .await?;
        match reply {
            StartReply::Accepted { operation } => return Ok(Json(operation)),
            StartReply::Waiting { instance } => target = instance.to_string(),
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(Error::conflict(
                "previous attempt cleanup is pending; retry the original start request",
            ));
        }

        tokio::time::sleep(START_RETRY_INTERVAL).await;
    }
}

pub(crate) async fn attempts(
    State(state): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Vec<Attempt>>> {
    state.call(control::Attempts { target }).await.map(Json)
}

pub(crate) async fn attempt(
    State(state): State<ApiState>,
    Path((target, attempt)): Path<(String, AttemptId)>,
) -> Result<Json<Attempt>> {
    state
        .call(control::GetAttempt { target, attempt })
        .await
        .map(Json)
}

pub(crate) async fn remove(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state
        .call(control::Mutate {
            target,
            request,
            kind: OperationKind::Remove,
        })
        .await
        .map(Json)
}

pub(crate) async fn exec(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecRequest>,
) -> Result<Response> {
    reject_internal(request.request_id)?;
    let selection = state
        .attachment_target(target, request.expected_attempt, Purpose::Command)
        .await?;
    if !request.bundles.is_empty() {
        deliver_bundles(&state, &selection, request.bundles).await?;
    }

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

// A retried exec delivers its bundles again; the same identity publishes the
// same files, so the command still sees exactly what it named.
async fn deliver_bundles(
    state: &ApiState,
    selection: &Selection,
    mounts: Vec<Mount>,
) -> Result<()> {
    Mount::validate_all(&mounts)?;
    let Selection::Local {
        channel: Some(channel),
        attempt,
        running: true,
    } = selection
    else {
        return Err(Error::unsupported(
            "exec delivers bundles only into running instances on this host",
        ));
    };
    let (root, channel, attempt) = (Arc::clone(&state.root), channel.clone(), *attempt);
    tokio::task::spawn_blocking(move || {
        bundle::check(&root, &mounts)?;
        mounts
            .iter()
            .try_for_each(|mount| bundle::deliver(&channel, attempt, &root, mount))
    })
    .await?
}

pub(crate) async fn exec_session(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecSessionRequest>,
) -> Result<Response> {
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

fn reject_internal(request: RequestId) -> Result<()> {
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
) -> Result<Response> {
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
) -> Result<Response> {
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StatusQuery {
    attempt: Option<AttemptId>,
    #[serde(default)]
    wait_ms: u64,
}

pub(crate) async fn exec_status(
    State(state): State<ApiState>,
    Path((target, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<StatusQuery>,
) -> Result<Response> {
    let action = cell_protocol::GuestAction::ExecStatus {
        exec_id: id.to_string(),
    };
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(query.wait_ms).min(MAX_STATUS_WAIT);
    match state
        .attachment_target(target, query.attempt, Purpose::Command)
        .await?
    {
        Selection::Local {
            channel: Some(channel),
            attempt,
            ..
        } => loop {
            let (channel, action) = (channel.clone(), action.clone());
            // A status lookup reports an unreachable guest as an unknown outcome.
            let result = tokio::task::spawn_blocking(move || {
                channel.request(attempt, label::EXEC_STATUS, action)
            })
            .await?
            .unwrap_or(cell_protocol::GuestResult::Exec {
                state: cell_protocol::ExecState::Unknown,
            });
            let running = matches!(
                result,
                cell_protocol::GuestResult::Exec {
                    state: cell_protocol::ExecState::Running
                }
            );
            if !running || tokio::time::Instant::now() + STATUS_INTERVAL > deadline {
                return Ok(Json(result).into_response());
            }

            tokio::time::sleep(STATUS_INTERVAL).await;
        },
        Selection::Local { channel: None, .. } => Ok(Json(cell_protocol::GuestResult::Exec {
            state: cell_protocol::ExecState::Unknown,
        })
        .into_response()),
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
) -> Result<Response> {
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
        Selection::Complete { result } => Ok(Json(result).into_response()),
        Selection::Remote { target } => {
            if attachments::accepts_proxy(&headers)
                && let Some(plan) = state.cluster.attachment_plan(target.node).await?
            {
                let value = state
                    .cluster
                    .delegate_attachment(
                        plan,
                        target,
                        AttachmentOperation::Logs {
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
                    AttachmentOperation::Logs {
                        offset: query.offset,
                        stream: LogStream::selected(query.serial),
                    },
                )
                .await?;
            let result: cell_protocol::GuestResult = cell_host::with_deadline(
                REMOTE_LOG_TIMEOUT,
                "remote log response",
                attachment::result(&mut channel),
            )
            .await??;
            Ok(Json(result).into_response())
        }
        Selection::Local { attempt, .. } => {
            let root = Arc::clone(&state.root);
            let result = tokio::task::spawn_blocking(move || {
                logs::local(
                    &root,
                    attempt,
                    query.offset,
                    LogStream::selected(query.serial),
                )
            })
            .await??;
            Ok(Json(result).into_response())
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct ResultQuery {
    attempt: Option<AttemptId>,
}

pub(crate) async fn result(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    Query(query): Query<ResultQuery>,
) -> Result<Response> {
    let attempt = match state
        .attachment_target(target, query.attempt, Purpose::Result)
        .await?
    {
        Selection::Local { attempt, .. } => attempt,
        Selection::Remote { target } => {
            let bytes = remote_result(&state, target).await?;
            return Ok(
                ([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response(),
            );
        }
        Selection::Complete { .. } => {
            return Err(Error::internal("a result selection is never complete"));
        }
    };
    let root = Arc::clone(&state.root);
    let bytes = tokio::task::spawn_blocking(move || {
        fs::read(root.attempt(attempt).result()).map_err(|error| {
            if error.kind() == io::ErrorKind::NotFound {
                Error::not_found(format!("attempt {attempt} has posted no result"))
            } else {
                error.into()
            }
        })
    })
    .await??;
    Ok(([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response())
}

async fn remote_result(state: &ApiState, target: Target) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let mut channel = state
            .cluster
            .attachments
            .open(
                target.clone(),
                AttachmentOperation::Result {
                    offset: bytes.len() as u64,
                },
            )
            .await?;
        let chunk: cell_protocol::GuestResult = cell_host::with_deadline(
            REMOTE_LOG_TIMEOUT,
            "remote result response",
            attachment::result(&mut channel),
        )
        .await??;
        chunk.validate()?;
        match chunk {
            cell_protocol::GuestResult::NoResult => {
                return Err(Error::not_found(format!(
                    "attempt {} has posted no result",
                    target.attempt
                )));
            }
            cell_protocol::GuestResult::Result {
                offset,
                size,
                bytes: part,
            } if offset == bytes.len() as u64 && size <= MAX_RESULT_BYTES as u64 => {
                bytes.extend_from_slice(&part);
                if bytes.len() as u64 == size {
                    return Ok(bytes);
                }
                if part.is_empty() {
                    return Err(Error::internal("remote result ended before its size"));
                }
            }
            _ => return Err(Error::internal("worker sent an invalid result response")),
        }
    }
}

pub(crate) fn routes() -> Router<ApiState> {
    Router::new()
        .route(route::HEALTH, get(health))
        .route(route::INSTANCES, post(create).get(list))
        .route(route::RUNS, post(run))
        .route(route::RUN, get(run_status))
        .route(route::RUN_CANCEL, post(cancel_run))
        .route(route::INSTANCE, get(inspect))
        .route(route::INSTANCE_STOP, post(stop))
        .route(route::INSTANCE_START, post(start))
        .route(route::INSTANCE_ATTEMPTS, get(attempts))
        .route(route::INSTANCE_ATTEMPT, get(attempt))
        .route(route::INSTANCE_REMOVE, post(remove))
        .route(route::INSTANCE_EXEC, post(exec))
        .route(route::INSTANCE_FILES, post(copy_files))
        .route(route::INSTANCE_TCP, get(tcp::attach))
        .route(route::INSTANCE_EXEC_SESSIONS, post(exec_session))
        .route(route::INSTANCE_EXEC_SESSION_ATTACH, get(session_attach))
        .route(route::INSTANCE_EXEC_STATUS, get(exec_status))
        .route(route::INSTANCE_LOGS, get(logs))
        .route(route::INSTANCE_RESULT, get(result))
        .route(route::OPERATION, get(operation))
}
