use std::{fs, io, sync::Arc, time::Duration};

use axum::{
    Json,
    extract::{ConnectInfo, Path, Query, Request},
    http::HeaderMap,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use capsid_attachment::{
    Operation as AttachmentOperation, Target,
    direct::Held,
    selection::{Purpose, Selection},
};
use capsid_attempt::logs;
use capsid_bundle as bundle;
use capsid_controller::reject_internal;
use capsid_error::{Error, Result};
use capsid_host::StateLayout;
use capsid_model::{
    Attempt, AttemptId, Instance, Operation, OperationId, OperationKind, RequestId,
    access::ObjectKind,
    admission::Operation as AdmissionOperation,
    api::{
        CopyRequest, CreateRequest, Creation, EXEC_PROTOCOL, ExecRequest, ExecSessionRequest,
        FILES_PROTOCOL, InstanceRequest, RunRequest, route,
    },
    bundle::Mount,
    logs::LogStream,
    run::{MAX_RESULT_BYTES, RunIntent, RunResponse},
};
use capsid_protocol::{ExecState, GuestAction, GuestResult, MAX_FRAME_BYTES, copy};
use capsid_runtime::label;
use serde::Deserialize;

use crate::{
    ApiState, PeerSocket,
    access::{Routes, collection, record},
    admission,
    attachments::{self, Client},
    control::{
        bundles::Check,
        instances::{self as control, StartReply},
    },
    octet_stream, tcp,
};

const START_REDIRECT_TIMEOUT: Duration = Duration::from_secs(10);

const START_RETRY_INTERVAL: Duration = Duration::from_millis(50);

const COPY_REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

// A status request with `wait_ms` asks the guest again at this interval until
// the command exits, so a waiting client sends one request instead of many.
const STATUS_INTERVAL: Duration = Duration::from_millis(20);

const MAX_STATUS_WAIT: Duration = Duration::from_secs(10);

async fn create(
    state: ApiState,
    headers: HeaderMap,
    Json(mut request): Json<CreateRequest>,
) -> Result<Json<Creation>> {
    let name = request.spec.name.to_string();
    request.spec = admission::admit(
        &state,
        AdmissionOperation::Create,
        request.request_id,
        Some(name),
        request.spec,
        true,
    )
    .await?
    .spec;
    state
        .reply(control::Create {
            request,
            transfer: state.transfer(&headers)?,
        })
        .await
}

async fn run_status(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<RunResponse>> {
    state.reply(control::RunStatus { request_id: id }).await
}

async fn cancel_run(state: ApiState, Path(id): Path<RequestId>) -> Result<Json<RunIntent>> {
    state.reply(control::CancelRun { request_id: id }).await
}

async fn run(state: ApiState, Json(mut request): Json<RunRequest>) -> Result<Json<RunResponse>> {
    let name = request.run.name.to_string();
    request.run = admission::admit(
        &state,
        AdmissionOperation::Run,
        request.request_id,
        Some(name),
        request.run,
        true,
    )
    .await?
    .spec;
    state.reply(control::Run { request }).await
}

async fn list(state: ApiState) -> Result<Json<Vec<Instance>>> {
    state.reply(control::List).await
}

async fn inspect(state: ApiState, Path(target): Path<String>) -> Result<Json<Instance>> {
    state.reply(control::Get { target }).await
}

async fn operation(state: ApiState, Path(id): Path<OperationId>) -> Result<Json<Operation>> {
    state.reply(control::GetOperation { id }).await
}

async fn stop(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state
        .reply(control::Mutate {
            target,
            request,
            kind: OperationKind::Stop,
        })
        .await
}

async fn start(
    state: ApiState,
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

async fn attempts(state: ApiState, Path(target): Path<String>) -> Result<Json<Vec<Attempt>>> {
    state.reply(control::Attempts { target }).await
}

async fn attempt(
    state: ApiState,
    Path((target, attempt)): Path<(String, AttemptId)>,
) -> Result<Json<Attempt>> {
    state.reply(control::GetAttempt { target, attempt }).await
}

async fn remove(
    state: ApiState,
    Path(target): Path<String>,
    Json(request): Json<InstanceRequest>,
) -> Result<Json<Operation>> {
    state
        .reply(control::Mutate {
            target,
            request,
            kind: OperationKind::Remove,
        })
        .await
}

async fn exec(
    state: ApiState,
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
            GuestAction::Exec {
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
    state
        .call(Check {
            mounts: mounts.clone(),
        })
        .await?;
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

async fn exec_session(
    state: ApiState,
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
            GuestAction::ExecSession {
                argv: request.argv,
                overrides: request.overrides,
                options: request.options,
                initial_size: request.initial_size,
            },
            attachments::accepts_proxy(&headers),
        )
        .await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionQuery {
    attempt: Option<AttemptId>,
    #[serde(default)]
    offset: u64,
}

async fn session_attach(
    state: ApiState,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path((target, id)): Path<(String, RequestId)>,
    Query(query): Query<SessionQuery>,
    mut request: Request,
) -> Result<Response> {
    let client = Client::accept(&mut request, peer, EXEC_PROTOCOL, "streaming exec")?;
    let permit = state.session(&state.sessions, "streaming attachment")?;
    let selection = state
        .attachment_target(target, query.attempt, Purpose::Command)
        .await?;
    attachments::attach_session(&state, selection, id, query.offset, client, permit).await
}

async fn copy_files(
    state: ApiState,
    ConnectInfo(peer): ConnectInfo<PeerSocket>,
    Path(target): Path<String>,
    mut request: Request,
) -> Result<Response> {
    let client = Client::accept(&mut request, peer, FILES_PROTOCOL, "file copy")?;
    let permit = state.session(&state.copies, "file-copy concurrency")?;
    let bytes = tokio::time::timeout(
        COPY_REQUEST_TIMEOUT,
        axum::body::to_bytes(request.into_body(), MAX_FRAME_BYTES),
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
    if request.action == copy::Action::Layer {
        return Err(Error::invalid(
            "a sandbox's changes leave through `capsid commit`, not a file copy",
        ));
    }

    attachments::open_copy(state, target, request, client, permit).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StatusQuery {
    attempt: Option<AttemptId>,
    #[serde(default)]
    wait_ms: u64,
}

async fn exec_status(
    state: ApiState,
    Path((target, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<StatusQuery>,
) -> Result<Response> {
    exec_outcome(&state, target, id, query.attempt, query.wait_ms, &headers).await
}

// Where the command `id` in `target` stands, waiting up to `wait_ms` while it
// runs.
pub(crate) async fn exec_outcome(
    state: &ApiState,
    target: String,
    id: RequestId,
    attempt: Option<AttemptId>,
    wait_ms: u64,
    headers: &HeaderMap,
) -> Result<Response> {
    let action = GuestAction::ExecStatus {
        exec_id: id.to_string(),
    };
    let deadline =
        tokio::time::Instant::now() + Duration::from_millis(wait_ms).min(MAX_STATUS_WAIT);
    match state
        .attachment_target(target, attempt, Purpose::Command)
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
            .unwrap_or(GuestResult::Exec {
                state: ExecState::Unknown,
            });
            let running = matches!(
                result,
                GuestResult::Exec {
                    state: ExecState::Running
                }
            );
            if !running || tokio::time::Instant::now() + STATUS_INTERVAL > deadline {
                return Ok(Json(result).into_response());
            }

            tokio::time::sleep(STATUS_INTERVAL).await;
        },
        Selection::Local { channel: None, .. } => Ok(Json(GuestResult::Exec {
            state: ExecState::Unknown,
        })
        .into_response()),
        selection => {
            state
                .guest_control(
                    selection,
                    label::EXEC_STATUS.into(),
                    action,
                    attachments::accepts_proxy(headers),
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

async fn logs(
    state: ApiState,
    Path(target): Path<String>,
    headers: HeaderMap,
    Query(query): Query<LogQuery>,
) -> Result<Response> {
    let (offset, stream) = (query.offset, LogStream::selected(query.serial));
    match state
        .attachment_target(target, query.attempt, Purpose::Logs { offset, stream })
        .await?
    {
        Selection::Complete { result } => Ok(Json(result).into_response()),
        Selection::Remote { target } => {
            let operation = AttachmentOperation::Logs { offset, stream };
            if let Some(plan) = state
                .relay_plan(target.node, attachments::accepts_proxy(&headers))
                .await?
            {
                return state
                    .delegate(plan, target, operation, Held::slot(()))
                    .await;
            }

            let result = state.cluster.attachments.request(target, operation).await?;
            Ok(Json(result).into_response())
        }
        Selection::Local { attempt, .. } => {
            let root = Arc::clone(&state.root);
            let result =
                tokio::task::spawn_blocking(move || logs::local(&root, attempt, offset, stream))
                    .await??;
            Ok(Json(result).into_response())
        }
    }
}

#[derive(Deserialize)]
pub(crate) struct ResultQuery {
    attempt: Option<AttemptId>,
}

async fn result(
    state: ApiState,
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
            return Ok(octet_stream(bytes));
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
    Ok(octet_stream(bytes))
}

async fn remote_result(state: &ApiState, target: Target) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        let chunk = state
            .cluster
            .attachments
            .request(
                target.clone(),
                AttachmentOperation::Result {
                    offset: bytes.len() as u64,
                },
            )
            .await?;
        match chunk {
            GuestResult::NoResult => {
                return Err(Error::not_found(format!(
                    "attempt {} has posted no result",
                    target.attempt
                )));
            }
            GuestResult::Result {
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

pub(crate) fn routes() -> Routes {
    Routes::new()
        .route(
            route::INSTANCES,
            collection(ObjectKind::Instance),
            post(create).get(list),
        )
        .route(route::RUNS, collection(ObjectKind::Instance), post(run))
        .route(
            route::RUN,
            collection(ObjectKind::Instance),
            get(run_status),
        )
        .route(
            route::RUN_CANCEL,
            collection(ObjectKind::Instance),
            post(cancel_run),
        )
        .route(route::INSTANCE, record(ObjectKind::Instance), get(inspect))
        .route(
            route::INSTANCE_STOP,
            record(ObjectKind::Instance),
            post(stop),
        )
        .route(
            route::INSTANCE_START,
            record(ObjectKind::Instance),
            post(start),
        )
        .route(
            route::INSTANCE_ATTEMPTS,
            record(ObjectKind::Instance),
            get(attempts),
        )
        .route(
            route::INSTANCE_ATTEMPT,
            record(ObjectKind::Instance),
            get(attempt),
        )
        .route(
            route::INSTANCE_REMOVE,
            record(ObjectKind::Instance),
            post(remove),
        )
        .route(
            route::INSTANCE_EXEC,
            record(ObjectKind::Instance).exec(),
            post(exec),
        )
        .route(
            route::INSTANCE_FILES,
            record(ObjectKind::Instance).exec(),
            post(copy_files),
        )
        .route(
            route::INSTANCE_TCP,
            record(ObjectKind::Instance).exec(),
            get(tcp::attach),
        )
        .route(
            route::INSTANCE_EXEC_SESSIONS,
            record(ObjectKind::Instance).output(),
            post(exec_session),
        )
        .route(
            route::INSTANCE_EXEC_SESSION_ATTACH,
            record(ObjectKind::Instance).exec(),
            get(session_attach),
        )
        .route(
            route::INSTANCE_EXEC_STATUS,
            record(ObjectKind::Instance).output(),
            get(exec_status),
        )
        .route(
            route::INSTANCE_LOGS,
            record(ObjectKind::Instance).output(),
            get(logs),
        )
        .route(
            route::INSTANCE_RESULT,
            record(ObjectKind::Instance).output(),
            get(result),
        )
        .route(
            route::OPERATION,
            collection(ObjectKind::Project),
            get(operation),
        )
}
