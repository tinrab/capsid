//! Select immutable attachment identities in the actor, then perform network I/O outside it.

use super::{Action, ApiError, ApiState, CopyRequest, Message, client_disconnected, proxy_session};
use crate::{
    cluster::attachments::{self as transport, Operation, Target},
    domain::{AttemptId, Instance, ObservedState},
    host,
    runs::RunError,
    store::{ControllerStore, StoreError},
    supervisor::{self, SupervisorConfig},
};
use axum::{
    Json,
    body::Body,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use std::{
    io,
    os::fd::OwnedFd,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::sync::oneshot;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum Selection {
    /// A VM on this host. `socket` is absent before its supervisor exists.
    Local {
        socket: Option<PathBuf>,
        attempt: AttemptId,
        running: bool,
    },
    Remote {
        target: Target,
    },
    Complete {
        result: cell_protocol::GuestResult,
    },
}
pub(super) fn check_expected(
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<(), ApiError> {
    if expected.is_some_and(|attempt| attempt != instance.attempt) {
        return Err(ApiError(
            StatusCode::CONFLICT,
            "selected VM attempt changed; command was not rerun".into(),
        ));
    }
    Ok(())
}

/// What a caller needs from an instance's VM.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Purpose {
    /// Read application or serial output from `offset`.
    Logs { offset: u64, serial: bool },
    /// Send a command to the running VM.
    Command,
}

/// Select where to read `target`'s logs or send it a command. Called in the
/// state actor; the caller performs the selected I/O outside it.
pub(crate) fn select(
    store: &ControllerStore,
    root: &Path,
    target: &str,
    attempt: Option<AttemptId>,
    purpose: Purpose,
) -> Result<Selection, RunError> {
    let instance = store.get(target)?;
    store.pool_access(instance.id, false)?;
    match purpose {
        Purpose::Logs { offset, serial } => {
            select_logs(store, root, &instance, attempt, offset, serial)
        }
        Purpose::Command => select_command(store, root, &instance, attempt),
    }
}

/// Retained logs when the attempt finished, its worker for a remote attempt,
/// or this host's attempt files.
fn select_logs(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    attempt: Option<AttemptId>,
    offset: u64,
    serial: bool,
) -> Result<Selection, RunError> {
    let attempt = attempt.unwrap_or(instance.attempt);
    if instance.worker.is_some()
        && let Some(log) = store.remote_completion_log(instance.id, attempt, serial)?
    {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }
    store.attempt(&instance.id.to_string(), attempt)?;
    if instance
        .completion
        .as_ref()
        .is_some_and(|c| c.attempt.id == attempt)
        && let Some(log) = store.completion_log(instance.id, serial)?
    {
        return Ok(Selection::Complete {
            result: log.chunk(offset),
        });
    }
    if let Some(node) = instance.worker {
        transport::require_capability(root, node)?;
        return Ok(Selection::Remote {
            target: Target {
                node,
                instance: instance.id,
                attempt,
            },
        });
    }
    Ok(Selection::Local {
        socket: None,
        attempt,
        running: false,
    })
}

/// The running VM of the instance's current attempt, which must be `expected`.
fn select_command(
    store: &ControllerStore,
    root: &Path,
    instance: &Instance,
    expected: Option<AttemptId>,
) -> Result<Selection, RunError> {
    if expected.is_some_and(|attempt| attempt != instance.attempt) {
        return Err(StoreError::Conflict(
            "selected VM attempt changed; command was not rerun".into(),
        )
        .into());
    }
    if let Some(node) = instance.worker {
        if expected.is_none() {
            return Err(StoreError::Conflict(
                "remote exec requires expected_attempt, so a retry never runs in a new VM".into(),
            )
            .into());
        }
        let target = Target {
            node,
            instance: instance.id,
            attempt: instance.attempt,
        };
        transport::check(store, &target, transport::Access::Application)?;
        transport::require_capability(root, node)?;
        return Ok(Selection::Remote { target });
    }
    if store.checkpoint_busy(instance.id)? || store.template_busy(instance.id)? {
        return Err(StoreError::Conflict(
            "instance is owned by an active checkpoint or template capture".into(),
        )
        .into());
    }
    let socket = match host::read_json::<SupervisorConfig>(
        &root
            .join("attempts")
            .join(instance.attempt.to_string())
            .join("supervisor.json"),
    ) {
        Ok(config) => Some(supervisor::vm_root(root, &config).join("vsock.sock")),
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    Ok(Selection::Local {
        socket,
        attempt: instance.attempt,
        running: matches!(instance.observed, ObservedState::Running { .. }),
    })
}

impl ApiState {
    pub(super) async fn attachment_target(
        &self,
        target: String,
        attempt: Option<AttemptId>,
        purpose: Purpose,
    ) -> Result<Selection, ApiError> {
        self.control(|reply| Message::Attachment {
            target,
            attempt,
            purpose,
            reply,
        })
        .await
    }
    pub(super) async fn remote_control(
        &self,
        target: Target,
        request_id: String,
        action: cell_protocol::GuestAction,
        proxy: bool,
    ) -> Result<Response, ApiError> {
        if proxy
            && let Some(plan) = self
                .cluster
                .attachment_plan((*self.root).clone(), target.node)
                .await?
        {
            let value = self
                .cluster
                .delegate_attachment(
                    (*self.root).clone(),
                    plan,
                    target,
                    Operation::Control { request_id, action },
                    Box::new(()),
                )
                .await?;
            return Ok(delegated(value));
        }
        let mut channel = self
            .cluster
            .attachments
            .open(target, Operation::Control { request_id, action })
            .await?;
        let result: cell_protocol::GuestResult =
            tokio::time::timeout(Duration::from_secs(3), transport::result(&mut channel))
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "remote command response timed out; outcome may be uncertain",
                    )
                })??;
        Ok(Json(serde_json::to_value(result).map_err(io::Error::other)?).into_response())
    }
}

impl ApiState {
    /// Send one guest control request to the selected VM, local or remote,
    /// without occupying the control-state actor during guest I/O.
    pub(super) async fn guest_control(
        &self,
        selection: Selection,
        request_id: String,
        action: cell_protocol::GuestAction,
        proxy: bool,
    ) -> Result<Response, ApiError> {
        match selection {
            Selection::Remote { target } => {
                self.remote_control(target, request_id, action, proxy).await
            }
            Selection::Local {
                socket: Some(socket),
                attempt,
                running: true,
            } => {
                let result = tokio::task::spawn_blocking(move || {
                    host::guest_request(&socket, attempt, &request_id, action)
                })
                .await
                .map_err(io::Error::other)??;
                Ok(Json(serde_json::to_value(result).map_err(io::Error::other)?).into_response())
            }
            Selection::Local { .. } | Selection::Complete { .. } => Err(ApiError(
                StatusCode::CONFLICT,
                "guest commands require a running instance".into(),
            )),
        }
    }
}

pub(super) fn accepts_proxy(headers: &HeaderMap) -> bool {
    headers
        .get(transport::direct::HEADER)
        .is_some_and(|v| v == "1")
}
pub(super) fn delegated(value: transport::direct::Delegation) -> Response {
    (
        StatusCode::ACCEPTED,
        [
            (transport::direct::HEADER, "1"),
            ("cache-control", "no-store"),
        ],
        Json(value),
    )
        .into_response()
}

pub(super) async fn attached(channel: &mut transport::Channel) -> io::Result<()> {
    use cell_protocol::session::{Event, Rejection};
    let event = tokio::time::timeout(Duration::from_secs(2), transport::read(channel))
        .await
        .map_err(|_| {
            io::Error::new(io::ErrorKind::TimedOut, "remote exec attachment timed out")
        })??;
    match event {
        Event::Attached => Ok(()),
        Event::Rejected {
            reason: Rejection::Busy,
        } => Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "command already attached",
        )),
        Event::Rejected {
            reason: Rejection::Unknown,
        } => Err(io::Error::new(
            io::ErrorKind::NotFound,
            "unknown command or attempt; command was not executed",
        )),
        Event::Rejected {
            reason: Rejection::OffsetAhead,
        } => Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "output offset is ahead of the command",
        )),
        Event::Error { message } => Err(io::Error::other(message)),
        _ => Err(io::Error::other(
            "unexpected remote guest attachment response",
        )),
    }
}

pub(super) async fn copy(
    state: ApiState,
    target: Target,
    request: CopyRequest,
    upgrade: hyper::upgrade::OnUpgrade,
    peer: Arc<OwnedFd>,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Result<Response, ApiError> {
    use cell_protocol::copy::{Ack, Response as CopyResponse};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut channel = state
        .cluster
        .attachments
        .open(
            target,
            Operation::Copy {
                request_id: request.request_id.to_string(),
                action: request.action,
            },
        )
        .await?;
    let response: CopyResponse = tokio::time::timeout(Duration::from_secs(2), transport::read(&mut channel)).await.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "remote copy handshake timed out; retry the original request identity to inspect its outcome"))??;
    match response {
        CopyResponse::Ready => {}
        CopyResponse::Complete { ref receipt } => {
            if receipt.request_id != request.request_id.to_string() {
                return Err(io::Error::other("remote copy receipt identity mismatch").into());
            }
            let mut bytes = Vec::new();
            cell_protocol::write_frame(
                &mut bytes,
                &Ack {
                    request_id: receipt.request_id.clone(),
                },
            )?;
            channel.write_all(&bytes).await?;
            channel.shutdown().await?;
            let mut trailing = [0; 1];
            let count = tokio::time::timeout(Duration::from_secs(2), channel.read(&mut trailing))
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "remote copy receipt acknowledgement timed out",
                    )
                })??;
            if count != 0 {
                return Err(io::Error::other("unexpected bytes after remote copy receipt").into());
            }
            return Ok(Json(response).into_response());
        }
        CopyResponse::Uncertain { .. } => {
            return Ok((StatusCode::CONFLICT, Json(response)).into_response());
        }
        CopyResponse::Rejected { .. } => {
            return Ok((StatusCode::UNPROCESSABLE_ENTITY, Json(response)).into_response());
        }
    }
    tokio::spawn(async move {
        let _permit = permit;
        if let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(5), upgrade).await {
            let _ = tokio::time::timeout(
                Duration::from_secs(cell_protocol::copy::DEADLINE_SECS),
                proxy_session(upgraded, channel, peer),
            )
            .await;
        }
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", "cell-files-v1")
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}

pub(super) struct ManagementScope {
    state: ApiState,
    id: AttemptId,
}
impl Drop for ManagementScope {
    fn drop(&mut self) {
        let (reply, _) = oneshot::channel();
        if self
            .state
            .sender
            .try_send(Message::Api {
                action: Box::new(Action::RemoteManagementClose(self.id)),
                reply,
            })
            .is_err()
        {
            eprintln!("remote management close remains pending until grant expiry");
        }
        if let Ok(mut active) = self.state.management_attachments.lock() {
            active.remove(&self.id);
        }
    }
}

pub(super) fn management_scope(
    state: ApiState,
    id: AttemptId,
) -> Result<ManagementScope, ApiError> {
    if !state
        .management_attachments
        .lock()
        .map_err(|_| io::Error::other("management attachment ownership is unavailable"))?
        .insert(id)
    {
        return Err(ApiError(StatusCode::SERVICE_UNAVAILABLE,"copy request already has an active attachment; retry its original identity after it ends".into()));
    }
    Ok(ManagementScope {
        state: state.clone(),
        id,
    })
}

pub(super) fn managed_copy(
    state: ApiState,
    target: Target,
    request: CopyRequest,
    upgrade: hyper::upgrade::OnUpgrade,
    peer: Arc<OwnedFd>,
    permit: tokio::sync::OwnedSemaphorePermit,
    scope: ManagementScope,
) -> Result<Response, ApiError> {
    tokio::spawn(async move {
        let _permit = permit;
        let _scope = scope;
        let broker = Arc::clone(&state.cluster.attachments);
        let work = async {
            let Ok(Ok(upgraded)) = tokio::time::timeout(Duration::from_secs(5), upgrade).await
            else {
                return;
            };
            let handshake = async {
                let deadline = tokio::time::Instant::now() + Duration::from_secs(35);
                loop {
                    let accepted: bool = serde_json::from_value(
                        state
                            .call(Action::RemoteManagementAccepted(target.attempt))
                            .await
                            .map_err(|error| io::Error::other(error.1))?
                            .0,
                    )
                    .map_err(io::Error::other)?;
                    if accepted {
                        break;
                    }
                    if tokio::time::Instant::now() >= deadline {
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "worker has not accepted management ownership",
                        ));
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                let mut channel = state
                    .cluster
                    .attachments
                    .open(
                        target,
                        Operation::ManagedCopy {
                            request_id: request.request_id.to_string(),
                            action: request.action.clone(),
                        },
                    )
                    .await?;
                let response: cell_protocol::copy::Response = tokio::time::timeout(
                    Duration::from_secs(cell_protocol::copy::DEADLINE_SECS),
                    transport::read(&mut channel),
                )
                .await
                .map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::TimedOut,
                        "management assets or guest startup remain pending",
                    )
                })??;
                match response {
                    cell_protocol::copy::Response::Ready => Ok(channel),
                    cell_protocol::copy::Response::Rejected { message }
                    | cell_protocol::copy::Response::Uncertain { message } => {
                        Err(io::Error::other(message))
                    }
                    cell_protocol::copy::Response::Complete { .. } => {
                        Err(io::Error::other("unexpected management handshake receipt"))
                    }
                }
            };
            let backend = tokio::select! {result=handshake=>result,_=client_disconnected(Arc::clone(&peer))=>return};
            match backend {
                Ok(channel) => {
                    let _ = tokio::time::timeout(
                        Duration::from_secs(cell_protocol::copy::DEADLINE_SECS),
                        proxy_session(upgraded, channel, peer),
                    )
                    .await;
                }
                Err(error) => {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut bytes = Vec::new();
                    let message = error.to_string().chars().take(512).collect::<String>();
                    let encoded = match request.action {
                        cell_protocol::copy::Action::Upload { .. } => cell_protocol::write_frame(
                            &mut bytes,
                            &cell_protocol::copy::Response::Rejected { message },
                        ),
                        cell_protocol::copy::Action::Download { .. } => {
                            cell_files::Snapshot::send_failure(&mut bytes, &message)
                        }
                    };
                    if encoded.is_ok() {
                        let mut wire = hyper_util::rt::TokioIo::new(upgraded);
                        let _ = tokio::time::timeout(Duration::from_secs(2), async {
                            wire.write_all(&bytes).await?;
                            wire.shutdown().await?;
                            let mut discard = [0; 4096];
                            while wire.read(&mut discard).await? > 0 {}
                            Ok::<(), io::Error>(())
                        })
                        .await;
                    }
                }
            }
        };
        tokio::select! {_=broker.stopped()=>{},_=work=>{}}
    });
    Response::builder()
        .status(StatusCode::SWITCHING_PROTOCOLS)
        .header("connection", "upgrade")
        .header("upgrade", "cell-files-v1")
        .body(Body::empty())
        .map_err(|error| io::Error::other(error).into())
}
