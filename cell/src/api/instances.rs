//! HTTP handlers for instances.

use super::*;

pub(super) async fn health(State(state): State<ApiState>) -> Json<Value> {
    Json(
        serde_json::json!({"sandbox_pool_version":crate::pool::VERSION,"http_publication_version":crate::publication::HTTP_VERSION,"template_service_version":crate::workload::TEMPLATE_SERVICE_VERSION,"template_job_version":crate::workload::TEMPLATE_JOB_VERSION,"private_network_version":crate::private_network::VERSION,"api_version":1,"autoscale_version":crate::autoscale::VERSION,"template_version":crate::template::VERSION,"publication_metrics_version":crate::publication::METRICS_VERSION,"session_checkpoint_version":crate::checkpoint::VERSION,"guest_checkpoint_version":cell_protocol::checkpoint::VERSION,"managed_secret_version":crate::secrets::MANAGEMENT_VERSION,"secret_environment_version":(state.mode == RuntimeMode::DiagnosticUnjailed).then_some(crate::secrets::ENVIRONMENT_VERSION),"managed_secret_key_configured":state.secret_key_configured,"exec_attempt_version":1,"copy_attempt_version":1,"remote_copy_version":cell_protocol::copy::VERSION,"remote_management_version":crate::remote_management::VERSION,"remote_attachment_version":crate::cluster::attachments::VERSION,"proxy_attachment_version":crate::cluster::attachments::direct::VERSION,"remote_attachment_channels":state.cluster.attachments.usage().ok(),"tcp_attachment_version":crate::client::TCP_ATTACHMENT_VERSION,"mode":state.mode,"tcp_forwarding_version":cell_protocol::forwarding::VERSION,"max_published_ports":cell_protocol::forwarding::MAX_PORTS,"egress_version":crate::egress::VERSION,"auto_remove_version":crate::domain::AUTO_REMOVE_VERSION,"workload_version":crate::workload::VERSION,"workload_placement_version":crate::workload::PLACEMENT_VERSION,"workload_update_version":crate::workload::UPDATE_VERSION,"job_version":crate::job::VERSION,"job_group_version":crate::job_group::VERSION,"remote_job_version":crate::job::REMOTE_VERSION,"service_publication_version":crate::publication::VERSION,"service_route_set_version":crate::publication::ROUTE_SET_VERSION,"max_routed_targets":crate::network::MAX_ROUTED_ATTEMPTS,"restart_version":crate::restart::VERSION,"readiness_version":cell_protocol::readiness::VERSION,"attempt_retention_version":crate::retention::VERSION,"historical_attempt_capacity":crate::retention::HISTORY_CAPACITY}),
    )
}
pub(super) async fn volume_create(
    State(s): State<ApiState>,
    Json(request): Json<crate::volume::CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::VolumeCreate(request)).await
}
pub(super) async fn volume_list(State(s): State<ApiState>) -> Result<Json<Value>, ApiError> {
    s.call(Action::Volumes).await
}
pub(super) async fn volume_inspect(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Volume(target)).await
}
pub(super) async fn volume_remove(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::volume::RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::VolumeRemove(target, request.request_id))
        .await
}
pub(super) async fn create(
    State(s): State<ApiState>,
    headers: HeaderMap,
    Json(v): Json<CreateRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Create(v, transfer(&headers)?)).await
}

pub(super) async fn run_status(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::RunStatus(id)).await
}

pub(super) async fn cancel_run(
    State(state): State<ApiState>,
    Path(id): Path<RequestId>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::CancelRun(id)).await
}

pub(super) async fn run(
    State(state): State<ApiState>,
    Json(request): Json<RunRequest>,
) -> Result<Json<Value>, ApiError> {
    state.call(Action::Run(request)).await
}
pub(super) async fn list(State(s): State<ApiState>) -> Result<Json<Value>, ApiError> {
    s.call(Action::List).await
}

pub(super) async fn deploy_workload(
    State(s): State<ApiState>,
    Json(request): Json<crate::workload::DeployRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Deploy(request)).await
}
pub(super) async fn workload_list(State(s): State<ApiState>) -> Result<Json<Value>, ApiError> {
    s.call(Action::Workloads).await
}
pub(super) async fn workload_inspect(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Workload(target)).await
}
pub(super) async fn workload_remove(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::workload::RemoveRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::WorkloadRemove(target, request)).await
}

pub(super) async fn workload_revisions(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::WorkloadRevisions(target)).await
}

pub(super) async fn job_runs(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::JobRuns(target)).await
}
pub(super) async fn job_run(
    State(s): State<ApiState>,
    Path((target, run)): Path<(String, crate::domain::JobRunId)>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::JobRun(target, run)).await
}
pub(super) async fn job_retry(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::job::RetryRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::JobRetry(target, request)).await
}

pub(super) async fn workload_rollback(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::workload::RollbackRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::WorkloadRollback(target, request)).await
}
pub(super) async fn workload_scale(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::workload::ScaleRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::WorkloadScale(target, request)).await
}

pub(super) async fn workload_autoscale(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::autoscale::Mutation>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Autoscale(target, request)).await
}
pub(super) async fn autoscale_queue(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::AutoscaleQueue(target)).await
}
pub(super) async fn autoscale_queue_mutation(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(request): Json<crate::autoscale::queue::Mutation>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::AutoscaleQueueMutation(target, request))
        .await
}
pub(super) async fn autoscale_queue_report(
    State(s): State<ApiState>,
    Path(target): Path<String>,
    Json(report): Json<crate::autoscale::queue::Report>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::AutoscaleQueueReport(target, report)).await
}
pub(super) async fn inspect(
    State(s): State<ApiState>,
    Path(v): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Get(v)).await
}
pub(super) async fn operation(
    State(s): State<ApiState>,
    Path(v): Path<OperationId>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Operation(v)).await
}
pub(super) async fn stop(
    State(s): State<ApiState>,
    Path(v): Path<String>,
    Json(r): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Mutation(v, r, OperationKind::Stop)).await
}
pub(super) async fn start(
    State(s): State<ApiState>,
    Path(mut target): Path<String>,
    Json(request): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let reply: StartReply =
            serde_json::from_value(s.call(Action::Start(target, request.clone())).await?.0)
                .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        match reply {
            StartReply::Accepted { operation } => return encode(operation).map(Json),
            StartReply::Waiting { instance } => target = instance.to_string(),
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(ApiError(
                StatusCode::CONFLICT,
                "previous attempt cleanup is pending; retry the original start request".into(),
            ));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
pub(super) async fn attempts(
    State(s): State<ApiState>,
    Path(target): Path<String>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Attempts(target, None)).await
}
pub(super) async fn attempt(
    State(s): State<ApiState>,
    Path((target, attempt)): Path<(String, AttemptId)>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Attempts(target, Some(attempt))).await
}
pub(super) async fn remove(
    State(s): State<ApiState>,
    Path(v): Path<String>,
    Json(r): Json<MutationRequest>,
) -> Result<Json<Value>, ApiError> {
    s.call(Action::Mutation(v, r, OperationKind::Remove)).await
}
pub(super) async fn exec(
    State(s): State<ApiState>,
    Path(v): Path<String>,
    headers: HeaderMap,
    Json(r): Json<ExecRequest>,
) -> Result<Response, ApiError> {
    if let attachments::Selection::Remote { target } = s
        .attachment_target(v.clone(), r.expected_attempt, None)
        .await?
    {
        return s
            .remote_control(
                target,
                r.request_id.to_string(),
                cell_protocol::GuestAction::Exec {
                    argv: r.argv,
                    overrides: r.overrides,
                },
                attachments::accepts_proxy(&headers),
            )
            .await;
    }
    s.call(Action::Exec(v, r))
        .await
        .map(IntoResponse::into_response)
}
pub(super) async fn exec_session(
    State(state): State<ApiState>,
    Path(target): Path<String>,
    headers: HeaderMap,
    Json(request): Json<ExecSessionRequest>,
) -> Result<Response, ApiError> {
    if let attachments::Selection::Remote { target } = state
        .attachment_target(target.clone(), request.expected_attempt, None)
        .await?
    {
        return state
            .remote_control(
                target,
                request.request_id.to_string(),
                cell_protocol::GuestAction::ExecSession {
                    argv: request.argv,
                    overrides: request.overrides,
                    options: request.options,
                    initial_size: request.initial_size,
                },
                attachments::accepts_proxy(&headers),
            )
            .await;
    }
    state
        .call(Action::ExecSession(target, request))
        .await
        .map(IntoResponse::into_response)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SessionQuery {
    attempt: Option<AttemptId>,
    #[serde(default)]
    offset: u64,
}

pub(super) async fn session_attach(
    State(state): State<ApiState>,
    axum::extract::ConnectInfo(PeerSocket(peer)): axum::extract::ConnectInfo<PeerSocket>,
    Path((target, id)): Path<(String, RequestId)>,
    Query(query): Query<SessionQuery>,
    mut request: axum::extract::Request,
) -> Result<Response, ApiError> {
    let peer = peer.ok_or_else(|| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "cannot retain streaming client socket identity".into(),
        )
    })?;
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
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "streaming exec requires a cell-exec-v1 HTTP upgrade".into(),
        ));
    }
    let permit = Arc::clone(&state.sessions)
        .try_acquire_owned()
        .map_err(|_| {
            ApiError(
                StatusCode::SERVICE_UNAVAILABLE,
                "streaming attachment limit reached".into(),
            )
        })?;
    let selection = state
        .attachment_target(target.clone(), query.attempt, None)
        .await?;
    let guest: Box<dyn AttachmentStream> =
        if let attachments::Selection::Remote { target } = selection {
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
                        crate::cluster::attachments::Operation::Attach {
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
                    crate::cluster::attachments::Operation::Attach {
                        exec_id: id.to_string(),
                        offset: query.offset,
                    },
                )
                .await?;
            attachments::attached(&mut channel).await?;
            Box::new(channel)
        } else {
            let endpoint: GuestEndpoint = serde_json::from_value(
                state
                    .call(Action::SessionAttach(target, id, query.attempt))
                    .await?
                    .0,
            )
            .map_err(io::Error::other)?;
            let socket = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let mut wire = host::connect_vsock(
            &endpoint.socket,
            cell_protocol::session::PORT,
            Duration::from_secs(2),
        )?;
        cell_protocol::write_frame(
            &mut wire,
            &cell_protocol::session::Attach {
                version: cell_protocol::session::VERSION,
                attempt_id: endpoint.attempt,
                exec_id: endpoint.request_id,
                offset: query.offset,
            },
        )?;
        match cell_protocol::read_frame::<cell_protocol::session::Event>(&mut wire)? {
            cell_protocol::session::Event::Attached => {}
            cell_protocol::session::Event::Error { message } => {
                return Err(io::Error::other(message));
            }
            cell_protocol::session::Event::Rejected { reason } => {
                use cell_protocol::session::Rejection;
                return Err(match reason {
                    Rejection::Busy => {
                        io::Error::new(io::ErrorKind::AlreadyExists, "command already attached")
                    }
                    Rejection::Unknown => io::Error::new(
                        io::ErrorKind::NotFound,
                        "unknown command, boot, or streaming version; command was not executed",
                    ),
                    Rejection::OffsetAhead => io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "output offset is ahead of the command",
                    ),
                });
            }
            _ => return Err(io::Error::other("unexpected guest attachment response")),
        }
        let socket: std::os::unix::net::UnixStream = wire.into_socket().into();
        socket.set_read_timeout(None)?;
        socket.set_write_timeout(None)?;
        socket.set_nonblocking(true)?;
        Ok(socket)
    })
    .await
    .map_err(io::Error::other)??;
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
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("Connection", "upgrade")
        .header("Upgrade", "cell-exec-v1")
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}

pub(super) async fn copy_files(
    State(state): State<ApiState>,
    axum::extract::ConnectInfo(PeerSocket(peer)): axum::extract::ConnectInfo<PeerSocket>,
    Path(target): Path<String>,
    mut request: axum::extract::Request,
) -> Result<Response, ApiError> {
    use cell_protocol::copy::{self, Ack, Response as CopyResponse};
    let proxy = attachments::accepts_proxy(request.headers());
    let peer = peer.ok_or_else(|| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "cannot retain file-copy client socket identity".into(),
        )
    })?;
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
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "file copy requires a cell-files-v1 HTTP upgrade".into(),
        ));
    }
    let permit = Arc::clone(&state.copies).try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "file-copy concurrency limit reached".into(),
        )
    })?;
    let upgrade = hyper::upgrade::on(&mut request);
    let bytes = tokio::time::timeout(
        Duration::from_secs(2),
        axum::body::to_bytes(request.into_body(), cell_protocol::MAX_FRAME_BYTES),
    )
    .await
    .map_err(|_| {
        ApiError(
            StatusCode::REQUEST_TIMEOUT,
            "copy request body timed out".into(),
        )
    })?
    .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
    let request: CopyRequest = serde_json::from_slice(&bytes)
        .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
    cell_files::validate_copy_action(&request.action)
        .map_err(|error| ApiError(StatusCode::BAD_REQUEST, error.to_string()))?;
    let mut selected = target;
    let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let endpoint = loop {
        let target: CopyTarget = serde_json::from_value(
            state
                .call(Action::CopyEndpoint(selected.clone(), request.clone()))
                .await?
                .0,
        )
        .map_err(io::Error::other)?;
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
                            crate::cluster::attachments::Operation::ManagedCopy {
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
                            crate::cluster::attachments::Operation::Copy {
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
                    return Err(ApiError(
                        StatusCode::CONFLICT,
                        "application VM termination is still pending; copy has not started".into(),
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
                return Response::builder()
                    .status(StatusCode::SWITCHING_PROTOCOLS)
                    .header("Connection", "upgrade")
                    .header("Upgrade", "cell-files-v1")
                    .body(Body::empty())
                    .map_err(|error| io::Error::other(error).into());
            }
        }
    };
    let (response, socket) = tokio::task::spawn_blocking(move || -> io::Result<_> {
        let mut wire = host::connect_vsock(&endpoint.socket, copy::PORT, Duration::from_secs(2))?;
        cell_protocol::write_frame(
            &mut wire,
            &copy::Request {
                version: copy::VERSION,
                attempt_id: endpoint.attempt,
                request_id: endpoint.request_id.clone(),
                action: request.action,
            },
        )?;
        let response: CopyResponse = cell_protocol::read_frame(&mut wire)?;
        match &response {
            CopyResponse::Complete { receipt } => {
                if receipt.request_id != endpoint.request_id {
                    return Err(io::Error::other("copy receipt identity mismatch"));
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
                let socket: std::os::unix::net::UnixStream = wire.into_socket().into();
                socket.set_read_timeout(None)?;
                socket.set_write_timeout(None)?;
                socket.set_nonblocking(true)?;
                Ok((response, Some(socket)))
            }
            _ => Ok((response, None)),
        }
    })
    .await
    .map_err(io::Error::other)??;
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
            let _ = tokio::time::timeout(
                Duration::from_secs(copy::DEADLINE_SECS),
                proxy_session(upgraded, guest, peer),
            )
            .await;
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("Connection", "upgrade")
        .header("Upgrade", "cell-files-v1")
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}

pub(super) trait AttachmentStream:
    tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send
{
}
impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> AttachmentStream for T {}

pub(super) async fn proxy_session(
    upgraded: hyper::upgrade::Upgraded,
    mut guest: impl AttachmentStream,
    descriptor: Arc<OwnedFd>,
) -> io::Result<()> {
    let mut client = hyper_util::rt::TokioIo::new(upgraded);
    let relay = async {
        tokio::io::copy_bidirectional_with_sizes(&mut client, &mut guest, 8192, 8192)
            .await
            .map(|_| ())
    };
    tokio::select! { result = relay => result, result = client_disconnected(descriptor) => result }
}

pub(super) async fn exec_status(
    State(s): State<ApiState>,
    Path((v, id)): Path<(String, RequestId)>,
    headers: HeaderMap,
    Query(query): Query<SessionQuery>,
) -> Result<Response, ApiError> {
    if let attachments::Selection::Remote { target } =
        s.attachment_target(v.clone(), query.attempt, None).await?
    {
        return s
            .remote_control(
                target,
                "exec-status".into(),
                cell_protocol::GuestAction::ExecStatus {
                    exec_id: id.to_string(),
                },
                attachments::accepts_proxy(&headers),
            )
            .await;
    }
    s.call(Action::ExecStatus(v, id, query.attempt))
        .await
        .map(IntoResponse::into_response)
}
#[derive(Deserialize)]
pub(super) struct LogQuery {
    #[serde(default)]
    offset: u64,
    #[serde(default)]
    serial: bool,
    attempt: Option<AttemptId>,
}
pub(super) async fn logs(
    State(s): State<ApiState>,
    Path(v): Path<String>,
    headers: HeaderMap,
    Query(q): Query<LogQuery>,
) -> Result<Response, ApiError> {
    match s
        .attachment_target(v.clone(), q.attempt, Some((q.offset, q.serial)))
        .await?
    {
        attachments::Selection::Complete { result } => {
            return Ok(
                Json(serde_json::to_value(result).map_err(io::Error::other)?).into_response(),
            );
        }
        attachments::Selection::Remote { target } => {
            if attachments::accepts_proxy(&headers)
                && let Some(plan) = s
                    .cluster
                    .attachment_plan((*s.root).clone(), target.node)
                    .await?
            {
                let value = s
                    .cluster
                    .delegate_attachment(
                        (*s.root).clone(),
                        plan,
                        target,
                        crate::cluster::attachments::Operation::Logs {
                            offset: q.offset,
                            serial: q.serial,
                        },
                        Box::new(()),
                    )
                    .await?;
                return Ok(attachments::delegated(value));
            }
            let mut channel = s
                .cluster
                .attachments
                .open(
                    target,
                    crate::cluster::attachments::Operation::Logs {
                        offset: q.offset,
                        serial: q.serial,
                    },
                )
                .await?;
            let result: cell_protocol::GuestResult = tokio::time::timeout(
                Duration::from_secs(3),
                crate::cluster::attachments::result(&mut channel),
            )
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "remote log response timed out")
            })??;
            return Ok(
                Json(serde_json::to_value(result).map_err(io::Error::other)?).into_response(),
            );
        }
        attachments::Selection::Local => {}
    }
    s.call(Action::Logs(v, q.offset, q.serial, q.attempt))
        .await
        .map(IntoResponse::into_response)
}
pub(super) async fn import(
    State(s): State<ApiState>,
    Path(v): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<Value>, ApiError> {
    let transfer = transfer(&headers)?.unwrap_or_default();
    let response_id = v.clone();
    let root = Arc::clone(&s.root);
    let cache = s.cache.clone();
    let permit = Arc::clone(&s.uploads).try_acquire_owned().map_err(|_| {
        ApiError(
            StatusCode::SERVICE_UNAVAILABLE,
            "cache transfer concurrency limit reached".to_owned(),
        )
    })?;
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        let _permit = permit;
        let (objects, manifest) =
            image::manifest_requirements(&v, &body).map_err(io::Error::other)?;
        let writer = cache.reserve(transfer, objects, Some(manifest), WriterKind::Transfer)?;
        image::import_manifest(&root, &v, &body, &writer).map_err(io::Error::other)?;
        writer.finish()?;
        Ok(())
    })
    .await
    .map_err(io::Error::other)??;
    Ok(Json(
        serde_json::json!({"image":response_id,"transfer":transfer}),
    ))
}
