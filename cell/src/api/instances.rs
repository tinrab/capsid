use std::{os::unix::net::UnixStream, sync::Arc, time::Duration};

use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::Deserialize;
use serde_json::Value;

use super::{
    Action, ApiState, AttachmentStream, CopyRequest, CopyTarget, CreateRequest, EXEC_PROTOCOL,
    ExecRequest, ExecSessionRequest, FILES_PROTOCOL, GuestEndpoint, InstanceAction,
    InstanceRequest, PeerSocket, RunRequest, StartReply, attachments, encode, files, proxy_session,
    switching_protocols, tcp, transfer,
};
use crate::{
    api::attachments::{Purpose, Selection},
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

pub(crate) async fn health(State(state): State<ApiState>) -> Json<Value> {
    Json(serde_json::json!({
        "api_version": versions::API,
        "mode": state.mode,
        "managed_secret_key_configured": state.secret_key_configured,
        "remote_attachment_channels": state.cluster.attachments.usage().ok(),
        "max_published_ports": cell_protocol::forwarding::MAX_PORTS,
        "max_routed_targets": MAX_ROUTED_ATTEMPTS,
        "historical_attempt_capacity": HISTORY_CAPACITY,
    }))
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
    axum::extract::ConnectInfo(PeerSocket(peer)): axum::extract::ConnectInfo<PeerSocket>,
    Path((target, id)): Path<(String, RequestId)>,
    Query(query): Query<SessionQuery>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    let peer = peer.ok_or_else(|| Error::busy("cannot retain streaming client socket identity"))?;
    let upgrade = request
        .headers()
        .get("upgrade")
        .and_then(|header| header.to_str().ok());
    let connection = request
        .headers()
        .get("connection")
        .and_then(|header| header.to_str().ok());
    if upgrade != Some("cell-exec-v1")
        || !connection.is_some_and(|header| {
            header
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
    {
        return Err(Error::invalid(
            "streaming exec requires a cell-exec-v1 HTTP upgrade",
        ));
    }

    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| Error::busy("streaming attachment limit reached"))?;
    let selection = state
        .attachment_target(target.clone(), query.attempt, Purpose::Command)
        .await?;
    let guest: Box<dyn AttachmentStream> = if let Selection::Remote { target } = selection {
        if attachments::accepts_proxy(request.headers())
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
                    Operation::Attach {
                        exec_id: id.to_string(),
                        offset: query.offset,
                    },
                    Box::new(permit),
                )
                .await?;
            return Ok(attachments::delegated(value));
        }

        let mut channel = state
            .cluster
            .attachments
            .open(
                target,
                Operation::Attach {
                    exec_id: id.to_string(),
                    offset: query.offset,
                },
            )
            .await?;
        attachments::attached(&mut channel).await?;
        Box::new(channel)
    } else {
        let Selection::Local {
            channel: Some(channel),
            attempt,
            running: true,
        } = selection
        else {
            return Err(Error::conflict("attachment requires a running instance"));
        };
        let endpoint = GuestEndpoint {
            channel,
            attempt: attempt.to_string(),
            request_id: id.to_string(),
        };
        let socket = tokio::task::spawn_blocking(move || -> Result<_> {
            let mut wire = endpoint
                .channel
                .connect(cell_protocol::ports::SESSION, Duration::from_secs(2))?;
            cell_protocol::write_frame(
                &mut wire,
                &cell_protocol::session::Attach {
                    version: cell_protocol::VERSION,
                    attempt_id: endpoint.attempt,
                    exec_id: endpoint.request_id,
                    offset: query.offset,
                },
            )?;
            match cell_protocol::read_frame::<cell_protocol::session::Event>(&mut wire)? {
                cell_protocol::session::Event::Attached => {}
                cell_protocol::session::Event::Error { message } => {
                    return Err(Error::internal(message));
                }
                cell_protocol::session::Event::Rejected { reason } => {
                    use cell_protocol::session::Rejection;
                    return Err(match reason {
                        Rejection::Busy => Error::conflict("command already attached"),
                        Rejection::Unknown => Error::not_found(
                            "unknown command, boot, or streaming version; command was not executed",
                        ),
                        Rejection::OffsetAhead => {
                            Error::invalid("output offset is ahead of the command")
                        }
                    });
                }
                _ => return Err(Error::internal("unexpected guest attachment response")),
            }

            let socket: UnixStream = wire.into_socket().into();
            socket.set_read_timeout(None)?;
            socket.set_write_timeout(None)?;
            socket.set_nonblocking(true)?;
            Ok(socket)
        })
        .await??;
        Box::new(tokio::net::UnixStream::from_std(socket)?)
    };
    let upgrade = hyper::upgrade::on(&mut request);
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(5), upgrade).await {
            // Socket EOF releases only the attachment. The guest retains all
            // process descriptors and drains output even without a client.
            let _ = proxy_session(upgraded, guest, peer).await;
        }
    });
    Ok(switching_protocols(EXEC_PROTOCOL))
}

pub(crate) async fn copy_files(
    State(state): State<ApiState>,
    axum::extract::ConnectInfo(PeerSocket(peer)): axum::extract::ConnectInfo<PeerSocket>,
    Path(target): Path<String>,
    mut request: axum::extract::Request,
) -> Result<Response, Error> {
    use cell_protocol::copy::{self, Ack, Response as CopyResponse};
    let proxy = attachments::accepts_proxy(request.headers());
    let peer = peer.ok_or_else(|| Error::busy("cannot retain file-copy client socket identity"))?;
    let upgrade = request
        .headers()
        .get("upgrade")
        .and_then(|value| value.to_str().ok());
    let connection = request
        .headers()
        .get("connection")
        .and_then(|value| value.to_str().ok());
    if upgrade != Some("cell-files-v1")
        || !connection.is_some_and(|value| {
            value
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("upgrade"))
        })
    {
        return Err(Error::invalid(
            "file copy requires a cell-files-v1 HTTP upgrade",
        ));
    }

    let permit = Arc::clone(&state.copies)
        .try_acquire_owned()
        .map_err(|_| Error::busy("file-copy concurrency limit reached"))?;
    let upgrade = hyper::upgrade::on(&mut request);
    let bytes = tokio::time::timeout(
        Duration::from_secs(2),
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
    let mut selected = target;
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let endpoint = loop {
        let target: CopyTarget = serde_json::from_value(
            state
                .call(Action::Instance(InstanceAction::CopyEndpoint {
                    target: selected.clone(),
                    request: request.clone(),
                }))
                .await?
                .0,
        )?;
        match target {
            CopyTarget::Complete { receipt } => {
                return Ok(Json(copy::Response::Complete { receipt }).into_response());
            }
            CopyTarget::ManagedRemote { target } => {
                let scope = attachments::management_scope(state.clone(), target.attempt)?;
                if proxy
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
                            Operation::ManagedCopy {
                                request_id: request.request_id.to_string(),
                                action: request.action,
                            },
                            Box::new((permit, scope)),
                        )
                        .await?;
                    return Ok(attachments::delegated(value));
                }
                return attachments::managed_copy(
                    state, target, request, upgrade, peer, permit, scope,
                );
            }
            CopyTarget::Remote { target } => {
                if proxy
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
                            Operation::Copy {
                                request_id: request.request_id.to_string(),
                                action: request.action,
                            },
                            Box::new(permit),
                        )
                        .await?;
                    return Ok(attachments::delegated(value));
                }
                return attachments::copy(state, target, request, upgrade, peer, permit).await;
            }
            CopyTarget::Running { endpoint } => break endpoint,
            CopyTarget::Waiting { instance } => {
                if tokio::time::Instant::now() >= wait_deadline {
                    return Err(Error::conflict(
                        "application VM termination is still pending; copy has not started",
                    ));
                }

                // Pin the first resolved instance while waiting. Name reuse
                // cannot redirect a delayed copy into another instance.
                selected = instance.to_string();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            CopyTarget::Managed { attempt, staging } => {
                tokio::spawn(async move {
                    let _permit = permit;
                    match tokio::time::timeout(Duration::from_secs(5), upgrade).await {
                        Ok(Ok(upgraded)) => {
                            if let Err(error) =
                                files::relay(state, attempt, staging, request, upgraded).await
                            {
                                eprintln!("managed copy: {error}");
                            }
                        }
                        _ => files::abandon(&state, attempt).await,
                    }
                });
                return Ok(switching_protocols(FILES_PROTOCOL));
            }
        }
    };
    let (response, socket) = tokio::task::spawn_blocking(move || -> Result<_> {
        let mut wire = endpoint
            .channel
            .connect(cell_protocol::ports::COPY, Duration::from_secs(2))?;
        cell_protocol::write_frame(
            &mut wire,
            &copy::Request {
                version: cell_protocol::VERSION,
                attempt_id: endpoint.attempt,
                request_id: endpoint.request_id.clone(),
                action: request.action,
            },
        )?;
        let response: CopyResponse = cell_protocol::read_frame(&mut wire)?;
        match &response {
            CopyResponse::Complete { receipt } => {
                if receipt.request_id != endpoint.request_id {
                    return Err(Error::internal("copy receipt identity mismatch"));
                }

                cell_protocol::write_frame(
                    &mut wire,
                    &Ack {
                        request_id: receipt.request_id.clone(),
                    },
                )?;
                Ok((response, None))
            }
            CopyResponse::Ready => {
                let socket: UnixStream = wire.into_socket().into();
                socket.set_read_timeout(None)?;
                socket.set_write_timeout(None)?;
                socket.set_nonblocking(true)?;
                Ok((response, Some(socket)))
            }
            _ => Ok((response, None)),
        }
    })
    .await??;
    let Some(socket) = socket else {
        return Ok(match response {
            CopyResponse::Complete { .. } => Json(response).into_response(),
            CopyResponse::Uncertain { .. } => {
                (StatusCode::CONFLICT, Json(response)).into_response()
            }
            _ => (StatusCode::UNPROCESSABLE_ENTITY, Json(response)).into_response(),
        });
    };
    let guest = tokio::net::UnixStream::from_std(socket)?;
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(5), upgrade).await {
            let _ =
                tokio::time::timeout(copy::DEADLINE, proxy_session(upgraded, guest, peer)).await;
        }
    });
    Ok(switching_protocols(FILES_PROTOCOL))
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
